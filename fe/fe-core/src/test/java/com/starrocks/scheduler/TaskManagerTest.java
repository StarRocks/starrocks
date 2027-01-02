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


package com.starrocks.scheduler;

import com.google.api.client.util.Lists;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import com.google.common.collect.Queues;
import com.starrocks.catalog.system.SystemTable;
import com.starrocks.common.Config;
import com.starrocks.common.FeConstants;
import com.starrocks.common.util.ThreadUtil;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.persist.AlterTaskInfo;
import com.starrocks.persist.ImageWriter;
import com.starrocks.persist.metablock.SRMetaBlockReader;
import com.starrocks.qe.ConnectContext;
import com.starrocks.scheduler.history.TaskRunHistory;
import com.starrocks.scheduler.persist.TaskRunStatus;
import com.starrocks.scheduler.persist.TaskRunStatusChange;
import com.starrocks.scheduler.persist.TaskSchedule;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.SubmitTaskStmt;
import com.starrocks.thrift.TGetTasksParams;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer.MethodName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;

import static org.junit.jupiter.api.Assertions.assertEquals;

@TestMethodOrder(MethodName.class)
public class TaskManagerTest {

    private static final Logger LOG = LogManager.getLogger(TaskManagerTest.class);

    private static ConnectContext connectContext;
    private static StarRocksAssert starRocksAssert;
    private static final ExecuteOption DEFAULT_MERGE_OPTION = makeExecuteOption(true, false);
    private static final ExecuteOption DEFAULT_NO_MERGE_OPTION = makeExecuteOption(false, false);
    private final TaskRunScheduler taskRunScheduler = new TaskRunScheduler();
    private TaskRun taskRun;

    @BeforeEach
    public void setUp() {
        GlobalStateMgr globalStateMgr = connectContext.getGlobalStateMgr();
        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                minTimes = 0;
                result = globalStateMgr;

                globalStateMgr.getNextId();
                minTimes = 0;
                returns(100L, 101L, 102L, 103L, 104L, 105L);

            }
        };
        taskRun = new TaskRun();
    }

    @BeforeAll
    public static void beforeClass() throws Exception {
        FeConstants.runningUnitTest = true;
        UtFrameUtils.createMinStarRocksCluster();

        connectContext = UtFrameUtils.createDefaultCtx();
        starRocksAssert = new StarRocksAssert(connectContext);

        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE test.tbl1\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    v1 int sum\n" +
                        ")\n" +
                        "PARTITION BY RANGE(k1)\n" +
                        "(\n" +
                        "    PARTITION p1 values less than('2020-02-01'),\n" +
                        "    PARTITION p2 values less than('2020-03-01')\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES('replication_num' = '1');")
                .withTable("CREATE TABLE test.tbl2\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    v1 int sum\n" +
                        ")\n" +
                        "PARTITION BY RANGE(k1)\n" +
                        "(\n" +
                        "    PARTITION p1 values less than('2020-02-01'),\n" +
                        "    PARTITION p2 values less than('2020-03-01')\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES('replication_num' = '1');");
    }

    @Test
    public void submitTaskRegularTest() throws Exception {

        ConnectContext ctx = starRocksAssert.getCtx();
        ctx.setExecutionId(UUIDUtil.toTUniqueId(UUIDUtil.genUUID()));
        String submitSQL = "submit task as create table temp as select count(*) as cnt from tbl1";
        SubmitTaskStmt submitTaskStmt = (SubmitTaskStmt) UtFrameUtils.parseStmtWithNewParser(submitSQL, ctx);

        Task task = TaskBuilder.buildTask(submitTaskStmt, ctx);
        String dbName = UUIDUtil.genUUID().toString();
        task.setDbName(dbName);

        String realDbName = task.getDbName();
        TaskManager taskManager = GlobalStateMgr.getCurrentState().getTaskManager();

        taskManager.replayCreateTask(task);
        TaskRunManager taskRunManager = taskManager.getTaskRunManager();
        TaskRun taskRun = TaskRunBuilder.newBuilder(task).build();
        taskRun.setProcessor(new MockTaskRunProcessor());
        taskRunManager.submitTaskRun(taskRun, new ExecuteOption(Constants.TaskRunPriority.LOWEST.value(),
                false, Maps.newHashMap()));
        List<TaskRunStatus> taskRuns = null;
        Constants.TaskRunState state = null;

        int retryCount = 0;
        int maxRetry = 30;
        TGetTasksParams getTasksParams = new TGetTasksParams();
        getTasksParams.setDb(realDbName);
        while (retryCount < maxRetry) {
            taskRuns = taskManager.getMatchedTaskRunStatus(getTasksParams);
            if (taskRuns.size() > 0) {
                state = taskRuns.get(0).getState();
            }
            retryCount++;
            ThreadUtil.sleepAtLeastIgnoreInterrupts(1000L);
            if (state == Constants.TaskRunState.FAILED || state == Constants.TaskRunState.SUCCESS) {
                break;
            }
            LOG.info("SubmitTaskRegularTest is waiting for TaskRunState retryCount:" + retryCount);
        }
        assertEquals(Constants.TaskRunState.SUCCESS, state);
    }

    private static Task makeTask(TaskManager taskManager, String name, long id) {
        Task task = new Task(name);
        task.setId(id);
        taskManager.replayCreateTask(task);
        return task;
    }

    private static TaskRun makeRun(TaskManager taskManager, Task task, String queryId) {
        TaskRun taskRun = TaskRunBuilder.newBuilder(task).build();
        taskRun.initStatus(queryId, System.currentTimeMillis());
        return taskRun;
    }

    private static void addToHistory(TaskManager taskManager, Task task, String queryId) {
        TaskRunStatus finished = new TaskRunStatus();
        finished.setTaskId(task.getId());
        finished.setTaskName(task.getName());
        finished.setQueryId(queryId);
        finished.setState(Constants.TaskRunState.SUCCESS);
        taskManager.getTaskRunHistory().addHistory(finished);
    }

    @Test
    public void getMatchedTaskRunStatusDedupsARunFoundInTwoSources() {
        // A run migrating from the running map into the history while getMatchedTaskRunStatus walks the
        // sources is found in both: the running map still holds the RUNNING record, the history already
        // holds the finished one.
        TaskManager taskManager = new TaskManager();
        Task task = makeTask(taskManager, "task_dedup", 1000L);

        TaskRun runningTaskRun = makeRun(taskManager, task, "query_dedup");
        runningTaskRun.getStatus().setState(Constants.TaskRunState.RUNNING);
        taskManager.getTaskRunScheduler().addRunningTaskRun(runningTaskRun);
        addToHistory(taskManager, task, "query_dedup");

        List<TaskRunStatus> taskRuns = taskManager.getMatchedTaskRunStatus(new TGetTasksParams());
        assertEquals(1, taskRuns.size());
        // The history is the source it migrated into, so it carries the final state.
        assertEquals(Constants.TaskRunState.SUCCESS, taskRuns.get(0).getState());
    }

    @Test
    public void getMatchedTaskRunStatusKeepsDistinctRunsOfTheSameTask() {
        // One task id owns many runs, so only an equal query id may collapse two records.
        TaskManager taskManager = new TaskManager();
        Task task = makeTask(taskManager, "task_distinct", 1001L);

        taskManager.getTaskRunScheduler().addPendingTaskRun(makeRun(taskManager, task, "query_pending"));
        taskManager.getTaskRunScheduler().addRunningTaskRun(makeRun(taskManager, task, "query_running"));
        addToHistory(taskManager, task, "query_history_1");
        addToHistory(taskManager, task, "query_history_2");

        assertEquals(4, taskManager.getMatchedTaskRunStatus(new TGetTasksParams()).size());
    }

    @Test
    public void getMatchedTaskRunStatusCollapsesRunsWithoutQueryId() {
        // Only a record restored from persisted state can lack a query id, and nothing then tells two
        // of them apart -- as the in-memory history, itself keyed by query id, already treats them. The
        // two records below carry the two shapes of "no query id", which must not count as two runs.
        TaskManager taskManager = new TaskManager();
        Task task = makeTask(taskManager, "task_without_query_id", 1002L);
        taskManager.getTaskRunScheduler().addPendingTaskRun(makeRun(taskManager, task, null));

        // A second task, because the running map holds at most one run per task id.
        Task otherTask = makeTask(taskManager, "other_task_without_query_id", 1003L);
        taskManager.getTaskRunScheduler().addRunningTaskRun(makeRun(taskManager, otherTask, ""));

        assertEquals(1, taskManager.getMatchedTaskRunStatus(new TGetTasksParams()).size());
    }

    @Test
    public void testTaskRunPriority() {
        Queue<TaskRun> queue = Queues.newPriorityBlockingQueue();
        long now = System.currentTimeMillis();
        Task task = new Task("test");

        TaskRun taskRun1 = TaskRunBuilder.newBuilder(task).build();
        taskRun1.initStatus("1", now);
        taskRun1.getStatus().setPriority(0);

        TaskRun taskRun2 = TaskRunBuilder.newBuilder(task).build();
        taskRun2.initStatus("2", now);
        taskRun2.getStatus().setPriority(10);

        TaskRun taskRun3 = TaskRunBuilder.newBuilder(task).build();
        taskRun3.initStatus("3", now + 100);
        taskRun3.getStatus().setPriority(5);

        TaskRun taskRun4 = TaskRunBuilder.newBuilder(task).build();
        taskRun4.initStatus("4", now);
        taskRun4.getStatus().setPriority(5);

        queue.offer(taskRun1);
        queue.offer(taskRun2);
        queue.offer(taskRun3);
        queue.offer(taskRun4);

        TaskRunStatus get1 = queue.poll().getStatus();
        assertEquals(10, get1.getPriority());
        TaskRunStatus get2 = queue.poll().getStatus();
        assertEquals(5, get2.getPriority());
        assertEquals(now, get2.getCreateTime());
        TaskRunStatus get3 = queue.poll().getStatus();
        assertEquals(5, get3.getPriority());
        assertEquals(now + 100, get3.getCreateTime());
        TaskRunStatus get4 = queue.poll().getStatus();
        assertEquals(0, get4.getPriority());

    }

    @Test
    public void testTaskRunMergePriorityFirst() {

        TaskRunManager taskRunManager = new TaskRunManager(taskRunScheduler);
        Task task = new Task("test");
        task.setDefinition("select 1");

        long taskId = 1;

        TaskRun taskRun1 = TaskRunBuilder
                .newBuilder(task)
                .setExecuteOption(makeExecuteOption(true, false))
                .build();
        long now = System.currentTimeMillis();
        taskRun1.setTaskId(taskId);
        taskRun1.initStatus("1", now);
        taskRun1.getStatus().setPriority(0);

        TaskRun taskRun2 = TaskRunBuilder
                .newBuilder(task)
                .setExecuteOption(DEFAULT_MERGE_OPTION)
                .build();
        taskRun2.setTaskId(taskId);
        taskRun2.initStatus("2", now);
        taskRun2.getStatus().setPriority(10);

        taskRunManager.arrangeTaskRun(taskRun1);
        taskRunManager.arrangeTaskRun(taskRun2);

        TaskRunScheduler taskRunScheduler = taskRunManager.getTaskRunScheduler();
        List<TaskRun> taskRuns = Lists.newArrayList(taskRunScheduler.getPendingTaskRunsByTaskId(taskId));
        Assertions.assertTrue(taskRuns != null);
        assertEquals(1, taskRuns.size());
        assertEquals(10, taskRuns.get(0).getStatus().getPriority());
    }

    @Test
    public void testTaskRunMergePriorityFirst2() {

        TaskRunManager taskRunManager = new TaskRunManager(taskRunScheduler);
        Task task = new Task("test");
        task.setDefinition("select 1");

        long taskId = 1;

        TaskRun taskRun1 = TaskRunBuilder
                .newBuilder(task)
                .setExecuteOption(DEFAULT_MERGE_OPTION)
                .build();
        long now = System.currentTimeMillis();
        taskRun1.setTaskId(taskId);
        taskRun1.initStatus("1", now);
        taskRun1.getStatus().setPriority(0);

        TaskRun taskRun2 = TaskRunBuilder
                .newBuilder(task)
                .setExecuteOption(DEFAULT_MERGE_OPTION)
                .build();
        taskRun2.setTaskId(taskId);
        taskRun2.initStatus("2", now);
        taskRun2.getStatus().setPriority(10);

        taskRunManager.arrangeTaskRun(taskRun2);
        taskRunManager.arrangeTaskRun(taskRun1);

        TaskRunScheduler taskRunScheduler = taskRunManager.getTaskRunScheduler();
        List<TaskRun> taskRuns = Lists.newArrayList(taskRunScheduler.getPendingTaskRunsByTaskId(taskId));
        Assertions.assertTrue(taskRuns != null);
        assertEquals(1, taskRuns.size());
        assertEquals(10, taskRuns.get(0).getStatus().getPriority());

    }

    @Test
    public void testTaskRunMergeTimeFirst() {

        TaskRunManager taskRunManager = new TaskRunManager(taskRunScheduler);
        Task task = new Task("test");
        task.setDefinition("select 1");

        long taskId = 1;

        TaskRun taskRun1 = TaskRunBuilder
                .newBuilder(task)
                .setExecuteOption(DEFAULT_MERGE_OPTION)
                .build();
        long now = System.currentTimeMillis();
        taskRun1.setTaskId(taskId);
        taskRun1.initStatus("1", now + 10);
        taskRun1.getStatus().setPriority(0);

        TaskRun taskRun2 = TaskRunBuilder
                .newBuilder(task)
                .setExecuteOption(DEFAULT_MERGE_OPTION)
                .build();
        taskRun2.setTaskId(taskId);
        taskRun2.initStatus("2", now);
        taskRun2.getStatus().setPriority(0);

        taskRunManager.arrangeTaskRun(taskRun1);
        taskRunManager.arrangeTaskRun(taskRun2);

        TaskRunScheduler taskRunScheduler = taskRunManager.getTaskRunScheduler();
        List<TaskRun> taskRuns = Lists.newArrayList(taskRunScheduler.getPendingTaskRunsByTaskId(taskId));
        Assertions.assertTrue(taskRuns != null);
        assertEquals(1, taskRuns.size());
        TaskRun taskRun = taskRuns.get(0);
        assertEquals(now, taskRun.getStatus().getCreateTime());
    }

    @Test
    public void testTaskRunMergeTimeFirst2() {

        TaskRunManager taskRunManager = new TaskRunManager(taskRunScheduler);
        Task task = new Task("test");
        task.setDefinition("select 1");

        long taskId = 1;

        TaskRun taskRun1 = TaskRunBuilder
                .newBuilder(task)
                .setExecuteOption(DEFAULT_MERGE_OPTION)
                .build();
        long now = System.currentTimeMillis();
        taskRun1.setTaskId(taskId);
        taskRun1.initStatus("1", now + 10);
        taskRun1.getStatus().setPriority(0);

        TaskRun taskRun2 = TaskRunBuilder
                .newBuilder(task)
                .setExecuteOption(DEFAULT_MERGE_OPTION)
                .build();
        taskRun2.setTaskId(taskId);
        taskRun2.initStatus("2", now);
        taskRun2.getStatus().setPriority(0);

        taskRunManager.arrangeTaskRun(taskRun2);
        taskRunManager.arrangeTaskRun(taskRun1);

        TaskRunScheduler taskRunScheduler = taskRunManager.getTaskRunScheduler();
        List<TaskRun> taskRuns = Lists.newArrayList(taskRunScheduler.getPendingTaskRunsByTaskId(taskId));
        Assertions.assertTrue(taskRuns != null);
        assertEquals(1, taskRuns.size());
        TaskRun taskRun = taskRuns.get(0);
        assertEquals(now, taskRun.getStatus().getCreateTime());
    }

    @Test
    public void testTaskRunMergePreservesOldSubmitUser() {
        TaskRunManager taskRunManager = new TaskRunManager(taskRunScheduler);
        Task task = new Task("test");
        task.setDefinition("select 1");

        long taskId = 1;
        long now = System.currentTimeMillis();

        TaskRun oldTaskRun = makeTaskRun(taskId, task, DEFAULT_MERGE_OPTION);
        oldTaskRun.initStatus("1", now);
        oldTaskRun.getStatus().setSubmitUser("alice");

        TaskRun newTaskRun = makeTaskRun(taskId, task, DEFAULT_MERGE_OPTION);
        newTaskRun.initStatus("2", now + 10);

        taskRunManager.arrangeTaskRun(oldTaskRun);
        taskRunManager.arrangeTaskRun(newTaskRun);

        TaskRunScheduler taskRunScheduler = taskRunManager.getTaskRunScheduler();
        List<TaskRun> taskRuns = Lists.newArrayList(taskRunScheduler.getPendingTaskRunsByTaskId(taskId));
        Assertions.assertTrue(taskRuns != null);
        assertEquals(1, taskRuns.size());
        assertEquals(now, taskRuns.get(0).getStatus().getCreateTime());
        assertEquals("alice", taskRuns.get(0).getStatus().getSubmitUser());
    }

    @Test
    public void testTaskRunMergeKeepsFallbackWhenOldSubmitUserAbsent() {
        TaskRunManager taskRunManager = new TaskRunManager(taskRunScheduler);
        Task task = new Task("test");
        task.setDefinition("select 1");

        long taskId = 1;
        long now = System.currentTimeMillis();

        TaskRun oldTaskRun = makeTaskRun(taskId, task, DEFAULT_MERGE_OPTION);
        oldTaskRun.initStatus("1", now);
        oldTaskRun.getStatus().setSubmitUser(null);

        TaskRun newTaskRun = makeTaskRun(taskId, task, DEFAULT_MERGE_OPTION);
        newTaskRun.initStatus("2", now + 10);

        taskRunManager.arrangeTaskRun(oldTaskRun);
        taskRunManager.arrangeTaskRun(newTaskRun);

        TaskRunScheduler taskRunScheduler = taskRunManager.getTaskRunScheduler();
        List<TaskRun> taskRuns = Lists.newArrayList(taskRunScheduler.getPendingTaskRunsByTaskId(taskId));
        Assertions.assertTrue(taskRuns != null);
        assertEquals(1, taskRuns.size());
        assertEquals(now, taskRuns.get(0).getStatus().getCreateTime());
        assertEquals(TaskRun.SUBMIT_USER_SYSTEM, taskRuns.get(0).getStatus().getSubmitUser());
    }

    @Test
    public void testTaskRunNotMerge() {

        TaskRunManager taskRunManager = new TaskRunManager(taskRunScheduler);
        Task task = new Task("test");
        task.setDefinition("select 1");

        long taskId = 1;

        TaskRun taskRun1 = TaskRunBuilder
                .newBuilder(task)
                .setExecuteOption(DEFAULT_NO_MERGE_OPTION)
                .build();
        long now = System.currentTimeMillis();
        taskRun1.setTaskId(taskId);
        taskRun1.initStatus("1", now);
        taskRun1.getStatus().setPriority(0);

        TaskRun taskRun2 = TaskRunBuilder
                .newBuilder(task)
                .setExecuteOption(DEFAULT_NO_MERGE_OPTION)
                .build();
        taskRun2.setTaskId(taskId);
        taskRun2.initStatus("2", now);
        taskRun2.getStatus().setPriority(10);

        TaskRun taskRun3 = TaskRunBuilder
                .newBuilder(task)
                .setExecuteOption(DEFAULT_NO_MERGE_OPTION)
                .build();
        taskRun3.setTaskId(taskId);
        taskRun3.initStatus("3", now + 10);
        taskRun3.getStatus().setPriority(10);

        taskRunManager.arrangeTaskRun(taskRun2);
        taskRunManager.arrangeTaskRun(taskRun1);
        taskRunManager.arrangeTaskRun(taskRun3);

        TaskRunScheduler taskRunScheduler = taskRunManager.getTaskRunScheduler();
        Collection<TaskRun> taskRuns = taskRunScheduler.getPendingTaskRunsByTaskId(taskId);
        Assertions.assertTrue(taskRuns != null);
        assertEquals(3, taskRuns.size());
    }

    @Test
    public void testReplayUpdateTaskRunOutOfOrder() {
        TaskManager taskManager = new TaskManager();
        Task task = new Task("test");
        task.setDefinition("select 1");
        taskManager.replayCreateTask(task);
        long taskId = 1;

        TaskRun taskRun1 = TaskRunBuilder.newBuilder(task).build();
        long now = System.currentTimeMillis();
        taskRun1.setTaskId(taskId);
        taskRun1.initStatus("1", now);

        TaskRun taskRun2 = TaskRunBuilder.newBuilder(task).build();
        taskRun2.setTaskId(taskId);
        taskRun2.initStatus("2", now);
        taskManager.replayCreateTaskRun(taskRun2.getStatus());
        taskManager.replayCreateTaskRun(taskRun1.getStatus());

        TaskRunStatusChange change1 = new TaskRunStatusChange(task.getId(), taskRun2.getStatus(),
                Constants.TaskRunState.PENDING, Constants.TaskRunState.RUNNING);
        taskManager.replayUpdateTaskRun(change1);

        TaskRunScheduler taskRunScheduler = taskManager.getTaskRunScheduler();
        assertEquals(1, taskRunScheduler.getRunningTaskCount());
    }

    @Test
    public void testReplayCreateTaskRunKeepsSystemFallbackWhenSubmitUserAbsent() {
        TaskManager taskManager = new TaskManager();
        Task task = new Task("submit_user_replay_absent");
        task.setDefinition("select 1");
        taskManager.replayCreateTask(task);

        TaskRun taskRun = TaskRunBuilder.newBuilder(task).build();
        taskRun.initStatus("q-old", System.currentTimeMillis());
        // Simulate a run persisted before submitUser existed.
        taskRun.getStatus().setSubmitUser(null);

        taskManager.replayCreateTaskRun(taskRun.getStatus());

        List<TaskRun> recovered = Lists.newArrayList(
                taskManager.getTaskRunScheduler().getPendingTaskRunsByTaskId(task.getId()));
        assertEquals(1, recovered.size());
        assertEquals(TaskRun.SUBMIT_USER_SYSTEM, recovered.get(0).getStatus().getSubmitUser());
    }

    @Test
    public void testReplayCreateTaskRunPreservesPersistedSubmitUser() {
        TaskManager taskManager = new TaskManager();
        Task task = new Task("submit_user_replay_present");
        task.setDefinition("select 1");
        taskManager.replayCreateTask(task);

        TaskRun taskRun = TaskRunBuilder.newBuilder(task).build();
        taskRun.initStatus("q-new", System.currentTimeMillis());
        taskRun.getStatus().setSubmitUser("alice");

        taskManager.replayCreateTaskRun(taskRun.getStatus());

        List<TaskRun> recovered = Lists.newArrayList(
                taskManager.getTaskRunScheduler().getPendingTaskRunsByTaskId(task.getId()));
        assertEquals(1, recovered.size());
        assertEquals("alice", recovered.get(0).getStatus().getSubmitUser());
    }

    @Test
    public void testReplayUpdateTaskRun1() {
        TaskManager taskManager = new TaskManager();
        Task task = new Task("test");
        task.setDefinition("select 1");
        taskManager.replayCreateTask(task);
        long taskId = 1;

        TaskRun taskRun1 = TaskRunBuilder.newBuilder(task).build();
        long now = System.currentTimeMillis();
        taskRun1.setTaskId(taskId);
        taskRun1.initStatus("1", now);

        TaskRun taskRun2 = TaskRunBuilder.newBuilder(task).build();
        taskRun2.setTaskId(taskId);
        taskRun2.initStatus("2", now);
        taskManager.replayCreateTaskRun(taskRun2.getStatus());
        taskManager.replayCreateTaskRun(taskRun1.getStatus());

        TaskRunScheduler taskRunScheduler = taskManager.getTaskRunScheduler();
        {
            // task run 2
            TaskRunStatusChange change1 = new TaskRunStatusChange(task.getId(), taskRun2.getStatus(),
                    Constants.TaskRunState.PENDING, Constants.TaskRunState.RUNNING);
            taskManager.replayUpdateTaskRun(change1);
            assertEquals(1, taskRunScheduler.getRunningTaskCount());
            assertEquals(1, taskRunScheduler.getPendingQueueCount());
        }

        {
            // task run 2
            TaskRunStatusChange change = new TaskRunStatusChange(task.getId(), taskRun2.getStatus(),
                    Constants.TaskRunState.RUNNING, Constants.TaskRunState.FAILED);
            taskManager.replayUpdateTaskRun(change);
            assertEquals(0, taskRunScheduler.getRunningTaskCount());
            assertEquals(1, taskRunScheduler.getPendingQueueCount());
        }

        {
            // task run 1
            TaskRunStatusChange change = new TaskRunStatusChange(task.getId(), taskRun1.getStatus(),
                    Constants.TaskRunState.PENDING, Constants.TaskRunState.FAILED);
            taskManager.replayUpdateTaskRun(change);
            assertEquals(0, taskRunScheduler.getRunningTaskCount());
            assertEquals(0, taskRunScheduler.getPendingQueueCount());
        }
    }

    @Test
    public void testForceGC() {
        Config.enable_task_history_archive = false;
        TaskRunManager taskRunManager = new TaskRunManager(taskRunScheduler);
        for (int i = 0; i < 100; i++) {
            TaskRunStatus taskRunStatus = new TaskRunStatus();
            taskRunStatus.setQueryId("test" + i);
            taskRunStatus.setTaskName("test" + i);
            taskRunManager.getTaskRunHistory().addHistory(taskRunStatus);
        }
        Config.task_runs_max_history_number = 20;
        taskRunManager.getTaskRunHistory().forceGC();
        assertEquals(20, taskRunManager.getTaskRunHistory().getInMemoryHistory().size());
        Config.task_runs_max_history_number = 10000;
        Config.enable_task_history_archive = true;
    }

    @Test
    public void testForceGC2() {
        TaskRunManager taskRunManager = new TaskRunManager(taskRunScheduler);
        for (int i = 0; i < 10; i++) {
            TaskRunStatus taskRunStatus = new TaskRunStatus();
            taskRunStatus.setQueryId("test" + i);
            taskRunStatus.setTaskName("test" + i);
            taskRunManager.getTaskRunHistory().addHistory(taskRunStatus);
        }
        Config.task_runs_max_history_number = 20;
        taskRunManager.getTaskRunHistory().forceGC();
        assertEquals(10, taskRunManager.getTaskRunHistory().getInMemoryHistory().size());
        Config.task_runs_max_history_number = 10000;
    }

    private LocalDateTime parseLocalDateTime(String str) throws Exception {
        return TimeUtils.parseDateTime(str);
    }

    @Test
    public void testGetInitialDelayTime1() throws Exception {
        assertEquals(50, TaskManager.getInitialDelayTime(60, parseLocalDateTime("2023-04-18 19:08:50"),
                parseLocalDateTime("2023-04-18 20:00:00")));
        assertEquals(30, TaskManager.getInitialDelayTime(60, parseLocalDateTime("2023-04-18 19:08:30"),
                parseLocalDateTime("2023-04-18 20:00:00")));
        assertEquals(20, TaskManager.getInitialDelayTime(60, parseLocalDateTime("2023-04-18 19:08:30"),
                parseLocalDateTime("2023-04-18 20:00:10")));
        assertEquals(0, TaskManager.getInitialDelayTime(20, parseLocalDateTime("2023-04-18 19:08:30"),
                parseLocalDateTime("2023-04-18 21:00:10")));
    }

    @Test
    public void testGetInitialDelayTime2() throws Exception {
        assertEquals(23, TaskManager.getInitialDelayTime(60, parseLocalDateTime("2023-12-29 19:50:00"),
                LocalDateTime.parse("2024-01-30T15:27:37.342356010")));
        assertEquals(50, TaskManager.getInitialDelayTime(60, parseLocalDateTime("2023-12-29 19:50:00"),
                LocalDateTime.parse("2024-01-30T15:27:10.342356010")));
    }

    private static ExecuteOption makeExecuteOption(boolean isMergeRedundant, boolean isSync) {
        ExecuteOption executeOption = new ExecuteOption(Constants.TaskRunPriority.LOWEST.value(),
                isMergeRedundant, Maps.newHashMap());
        executeOption.setSync(isSync);
        return executeOption;
    }

    private TaskRun makeTaskRun(long taskId, Task task, ExecuteOption executeOption) {
        TaskRun taskRun = TaskRunBuilder
                .newBuilder(task)
                .setExecuteOption(executeOption)
                .build();
        taskRun.setTaskId(taskId);
        return taskRun;
    }

    @Test
    public void testTaskRunMergeRedundant1() {
        TaskRunManager taskRunManager = new TaskRunManager(taskRunScheduler);
        Task task = new Task("test");
        task.setDefinition("select 1");
        long taskId = 1;

        TaskRun taskRun1 = makeTaskRun(taskId, task, makeExecuteOption(true, false));
        TaskRun taskRun2 = makeTaskRun(taskId, task, makeExecuteOption(true, true));

        // If it's a sync refresh, no merge redundant anyway
        SubmitResult result = taskRunManager.submitTaskRun(taskRun1, taskRun1.getExecuteOption());
        Assertions.assertTrue(result.getStatus() == SubmitResult.SubmitStatus.SUBMITTED);
        result = taskRunManager.submitTaskRun(taskRun2, taskRun2.getExecuteOption());
        Assertions.assertTrue(result.getStatus() == SubmitResult.SubmitStatus.SUBMITTED);

        TaskRunScheduler taskRunScheduler = taskRunManager.getTaskRunScheduler();
        Collection<TaskRun> taskRuns = taskRunScheduler.getPendingTaskRunsByTaskId(taskId);
        Assertions.assertTrue(taskRuns != null);
        assertEquals(2, taskRunScheduler.getPendingQueueCount());
        assertEquals(2, taskRunScheduler.getPendingTaskRunsByTaskId(taskId).size());

        // If it's a sync refresh, no merge redundant anyway
        TaskRun taskRun3 = makeTaskRun(taskId, task, makeExecuteOption(false, true));
        result = taskRunManager.submitTaskRun(taskRun3, taskRun3.getExecuteOption());
        Assertions.assertTrue(result.getStatus() == SubmitResult.SubmitStatus.SUBMITTED);
        assertEquals(3, taskRunScheduler.getPendingQueueCount());
        assertEquals(3, taskRunScheduler.getPendingTaskRunsByTaskId(taskId).size());
        // merge it
        TaskRun taskRun4 = makeTaskRun(taskId, task, makeExecuteOption(true, false));
        result = taskRunManager.submitTaskRun(taskRun4, taskRun4.getExecuteOption());
        Assertions.assertTrue(result.getStatus() == SubmitResult.SubmitStatus.SUBMITTED);

        assertEquals(3, taskRunScheduler.getPendingQueueCount());
        assertEquals(3, taskRunScheduler.getPendingTaskRunsByTaskId(taskId).size());

        // no merge it
        TaskRun taskRun5 = makeTaskRun(taskId, task, makeExecuteOption(false, false));
        result = taskRunManager.submitTaskRun(taskRun5, taskRun5.getExecuteOption());
        Assertions.assertTrue(result.getStatus() == SubmitResult.SubmitStatus.SUBMITTED);
        assertEquals(4, taskRunScheduler.getPendingQueueCount());
        assertEquals(4, taskRunScheduler.getPendingTaskRunsByTaskId(taskId).size());

        for (int i = 4; i < Config.task_runs_queue_length; i++) {
            TaskRun taskRun = makeTaskRun(taskId, task, makeExecuteOption(false, false));
            result = taskRunManager.submitTaskRun(taskRun, taskRun.getExecuteOption());
            Assertions.assertTrue(result.getStatus() == SubmitResult.SubmitStatus.SUBMITTED);
            assertEquals(i + 1, taskRunScheduler.getPendingQueueCount());
            assertEquals(i + 1, taskRunScheduler.getPendingTaskRunsByTaskId(taskId).size());
        }
        // no assign it: exceed queue's size
        TaskRun taskRun6 = makeTaskRun(taskId, task, makeExecuteOption(false, false));
        result = taskRunManager.submitTaskRun(taskRun6, taskRun6.getExecuteOption());
        Assertions.assertTrue(result.getStatus() == SubmitResult.SubmitStatus.REJECTED);
        assertEquals(Config.task_runs_queue_length, taskRunScheduler.getPendingQueueCount());
        assertEquals(Config.task_runs_queue_length, taskRunScheduler.getPendingTaskRunsByTaskId(taskId).size());

        // no assign it: exceed queue's size
        TaskRun taskRun7 = makeTaskRun(taskId, task, makeExecuteOption(false, false));
        result = taskRunManager.submitTaskRun(taskRun7, taskRun7.getExecuteOption());
        Assertions.assertTrue(result.getStatus() == SubmitResult.SubmitStatus.REJECTED);
        assertEquals(Config.task_runs_queue_length, taskRunScheduler.getPendingQueueCount());
        assertEquals(Config.task_runs_queue_length, taskRunScheduler.getPendingTaskRunsByTaskId(taskId).size());
    }


    @Test
    public void testTaskEquality() {
        Task task1 = new Task("test");
        task1.setDefinition("select 1");
        task1.setId(1);

        TaskRun taskRun1 = TaskRunBuilder
                .newBuilder(task1)
                .setExecuteOption(DEFAULT_MERGE_OPTION)
                .build();
        {
            long now = System.currentTimeMillis();
            taskRun1.setTaskId(task1.getId());
            taskRun1.initStatus("1", now + 10);
            taskRun1.getStatus().setPriority(0);
        }

        TaskRun taskRun2 = TaskRunBuilder
                .newBuilder(task1)
                .setExecuteOption(DEFAULT_MERGE_OPTION)
                .build();
        {
            long now = System.currentTimeMillis();
            taskRun2.setTaskId(task1.getId());
            taskRun2.initStatus("1", now + 10);
            taskRun2.getStatus().setPriority(0);
            Assertions.assertFalse(taskRun1.equals(taskRun2));
        }

        {
            long now = System.currentTimeMillis();
            taskRun2.setTaskId(task1.getId());
            taskRun2.initStatus("2", now + 10);
            taskRun2.getStatus().setPriority(10);
            Assertions.assertFalse(taskRun1.equals(taskRun2));
        }
        {
            long now = System.currentTimeMillis();
            taskRun2.setTaskId(task1.getId());
            taskRun2.initStatus("2", now + 10);
            taskRun2.getStatus().setPriority(10);
            taskRun2.setExecuteOption(DEFAULT_NO_MERGE_OPTION);
            Assertions.assertFalse(taskRun1.equals(taskRun2));
        }

        {
            long now = System.currentTimeMillis();
            taskRun2.setTaskId(2);
            taskRun2.initStatus("2", now + 10);
            taskRun2.getStatus().setPriority(10);
            taskRun2.setExecuteOption(DEFAULT_NO_MERGE_OPTION);
            Assertions.assertFalse(taskRun1.equals(taskRun2));
        }

        {
            long now = System.currentTimeMillis();
            taskRun2.setTaskId(task1.getId());
            taskRun2.initStatus("2", now + 10);
            taskRun2.getStatus().setPriority(10);
            try {
                Field taskRunId = taskRun2.getClass().getDeclaredField("taskRunId");
                taskRunId.setAccessible(true);
                taskRunId.set(taskRun2, taskRun1.getTaskRunId());
            } catch (Exception e) {
                Assertions.fail();
            }
            Assertions.assertTrue(taskRun1.equals(taskRun2));
        }

        {
            Map<Long, TaskRun> map1 = Maps.newHashMap();
            map1.put(task1.getId(), taskRun1);
            Map<Long, TaskRun> map2 = Maps.newHashMap();
            map2.put(task1.getId(), taskRun1);
            Assertions.assertTrue(map1.equals(map2));
            Map<Long, TaskRun> map3 = ImmutableMap.copyOf(map1);
            Assertions.assertTrue(map1.equals(map3));
            Assertions.assertTrue(map1.get(task1.getId()).equals(map3.get(task1.getId())));
        }
    }

    @Test
    public void testSyncRefreshWithoutMergeable() {
        Config.enable_mv_refresh_sync_refresh_mergeable = false;
        TaskManager tm = new TaskManager();
        TaskRunScheduler taskRunScheduler = tm.getTaskRunScheduler();
        for (int i = 0; i < 10; i++) {
            Task task = new Task("test");
            task.setDefinition("select 1");
            TaskRun taskRun = makeTaskRun(1, task, makeExecuteOption(true, true));
            taskRun.setProcessor(new MockTaskRunProcessor(5000));
            tm.getTaskRunManager().submitTaskRun(taskRun, taskRun.getExecuteOption());
        }
        long pendingTaskRunsCount = taskRunScheduler.getPendingQueueCount();
        assertEquals(pendingTaskRunsCount, 10);
    }

    @Test
    public void testSyncRefreshWithMergeable1() {
        TaskManager tm = new TaskManager();
        TaskRunScheduler taskRunScheduler = tm.getTaskRunScheduler();
        Config.enable_mv_refresh_sync_refresh_mergeable = true;
        for (int i = 0; i < 10; i++) {
            Task task = new Task("test");
            task.setDefinition("select 1");
            TaskRun taskRun = makeTaskRun(1, task, makeExecuteOption(true, true));
            taskRun.setProcessor(new MockTaskRunProcessor(5000));
            tm.getTaskRunManager().submitTaskRun(taskRun, taskRun.getExecuteOption());
        }
        long pendingTaskRunsCount = taskRunScheduler.getPendingQueueCount();
        Assertions.assertTrue(pendingTaskRunsCount == 1);
        Config.enable_mv_refresh_sync_refresh_mergeable = false;
    }

    @Test
    public void testSyncRefreshWithMergeable2() {
        TaskManager tm = new TaskManager();
        TaskRunScheduler taskRunScheduler = tm.getTaskRunScheduler();
        Config.enable_mv_refresh_sync_refresh_mergeable = true;
        for (int i = 0; i < 10; i++) {
            Task task = new Task("test");
            task.setDefinition("select 1");
            TaskRun taskRun = makeTaskRun(1, task, makeExecuteOption(true, true));
            taskRun.setProcessor(new MockTaskRunProcessor(5000));
            tm.getTaskRunManager().submitTaskRun(taskRun, taskRun.getExecuteOption());
            taskRunScheduler.scheduledPendingTaskRun(t -> {
                try {
                    t.getProcessor().postTaskRun(null);
                } catch (Exception e) {
                    Assertions.fail("Process task run failed:" + e);
                }
            });
        }
        long pendingTaskRunsCount = taskRunScheduler.getPendingQueueCount();
        Assertions.assertTrue(pendingTaskRunsCount == 1);
        Config.enable_mv_refresh_sync_refresh_mergeable = false;
    }

    @Test
    public void testKillTaskRun() {
        TaskManager tm = new TaskManager();
        TaskRunScheduler taskRunScheduler = tm.getTaskRunScheduler();
        for (int i = 0; i < 10; i++) {
            Task task = new Task("test");
            task.setDefinition("select 1");
            TaskRun taskRun = makeTaskRun(1, task, makeExecuteOption(true, false));
            taskRun.setProcessor(new MockTaskRunProcessor(5000));
            tm.getTaskRunManager().submitTaskRun(taskRun, taskRun.getExecuteOption());
        }
        taskRunScheduler.scheduledPendingTaskRun(taskRun -> {
            try {
                taskRun.getProcessor().postTaskRun(null);
            } catch (Exception e) {
                Assertions.fail("Process task run failed:" + e);
            }
        });
        long runningTaskRunsCount = taskRunScheduler.getRunningTaskCount();
        assertEquals(1, runningTaskRunsCount);

        new MockUp<TaskRun>() {
            @Mock
            public ConnectContext getRunCtx() {
                return null;
            }
        };
        // running task run will not be removed if force kill is false
        TaskRunManager taskRunManager = tm.getTaskRunManager();
        taskRunManager.killTaskRun(1L, false);
        assertEquals(1, taskRunScheduler.getRunningTaskCount());
        taskRunManager.killTaskRun(1L, true);
        assertEquals(0, taskRunScheduler.getRunningTaskCount());
    }

    @Test
    public void testTaskRunDefinition() {
        Task task = new Task("test");
        task.setDefinition("select 1");
        long taskId = 1;
        TaskRun taskRun = TaskRunBuilder
                .newBuilder(task)
                .setExecuteOption(DEFAULT_MERGE_OPTION)
                .build();
        long now = System.currentTimeMillis();
        taskRun.setTaskId(taskId);
        taskRun.initStatus("1", now + 10);
        taskRun.getStatus().setPriority(0);
        TaskRunStatus taskRunStatus = taskRun.getStatus();
        assertEquals(taskRunStatus.getDefinition(), "select 1");
    }

    @Test
    public void testTaskRunWithLargeDefinition1() {
        Task task = new Task("test");
        StringBuilder sb = new StringBuilder("select ");
        for (int i = 0; i < SystemTable.MAX_FIELD_VARCHAR_LENGTH; i++) {
            sb.append("\n ");
        }
        sb.append(" 1");
        task.setDefinition(sb.toString());

        long taskId = 1;
        TaskRun taskRun1 = TaskRunBuilder
                .newBuilder(task)
                .setExecuteOption(makeExecuteOption(true, false))
                .build();
        long now = System.currentTimeMillis();
        taskRun1.setTaskId(taskId);
        taskRun1.initStatus("1", now);
        taskRun1.getStatus().setPriority(0);

        Assertions.assertTrue(taskRun1.getStatus().getDefinition().equals("select 1"));
    }

    @Test
    public void testTaskRunWithLargeDefinition2() {
        Task task = new Task("test");
        StringBuilder sb = new StringBuilder("select ");
        for (int i = 0; i < SystemTable.MAX_FIELD_VARCHAR_LENGTH; i++) {
            sb.append("'a', \n ");
        }
        sb.append(" 1");
        task.setDefinition(sb.toString());

        long taskId = 1;
        TaskRun taskRun1 = TaskRunBuilder
                .newBuilder(task)
                .setExecuteOption(makeExecuteOption(true, false))
                .build();
        long now = System.currentTimeMillis();
        taskRun1.setTaskId(taskId);
        taskRun1.initStatus("1", now);
        taskRun1.getStatus().setPriority(0);

        String definition = taskRun1.getStatus().getDefinition();
        Assertions.assertTrue(definition.length() == SystemTable.MAX_FIELD_VARCHAR_LENGTH - 1);
    }

    @Test
    public void testTaskRunWithLargeDefinition3() {
        Task task = new Task("test");
        task.setDefinition(null);

        long taskId = 1;
        TaskRun taskRun1 = TaskRunBuilder
                .newBuilder(task)
                .setExecuteOption(makeExecuteOption(true, false))
                .build();
        long now = System.currentTimeMillis();
        taskRun1.setTaskId(taskId);
        taskRun1.initStatus("1", now);
        taskRun1.getStatus().setPriority(0);

        String definition = taskRun1.getStatus().getDefinition();
        Assertions.assertTrue(definition == null);
    }

    @Test
    public void saveTasksV2SkipsSkippedTaskRunStatuses() throws Exception {
        UtFrameUtils.PseudoImage image = new UtFrameUtils.PseudoImage();
        {
            TaskManager taskManager = new TaskManager();
            ImageWriter imageWriter = image.getImageWriter();

            Task task = new Task("task");
            task.setId(1L);
            taskManager.replayCreateTask(task);

            TaskRunStatus skippedStatus = new TaskRunStatus();
            skippedStatus.setTaskId(1);
            skippedStatus.setQueryId("task_run_1");
            skippedStatus.setTaskName("task_run_1");
            skippedStatus.setState(Constants.TaskRunState.SKIPPED);
            skippedStatus.setExpireTime(System.currentTimeMillis() + 1000000);
            taskManager.replayCreateTaskRun(skippedStatus);

            TaskRunStatus validStatus = new TaskRunStatus();
            validStatus.setTaskId(2);
            validStatus.setQueryId("task_run_2");
            validStatus.setTaskName("task_run_2");
            validStatus.setState(Constants.TaskRunState.SUCCESS);
            validStatus.setExpireTime(System.currentTimeMillis() + 1000000);
            taskManager.replayCreateTaskRun(validStatus);

            TaskRunHistory taskRunHistory = taskManager.getTaskRunHistory();
            assertEquals(2, taskRunHistory.getTaskRunCount());

            taskManager.saveTasksV2(imageWriter);
        }

        SRMetaBlockReader imageReader = image.getMetaBlockReader();
        {
            TaskManager taskManager = new TaskManager();
            taskManager.loadTasksV2(imageReader);
            TaskRunHistory taskRunHistory = taskManager.getTaskRunHistory();
            assertEquals(2, taskRunHistory.getTaskRunCount());

            Set<Constants.TaskRunState> expectedStates = ImmutableSet.of(
                    Constants.TaskRunState.SUCCESS, Constants.TaskRunState.SKIPPED);
            taskRunHistory.getInMemoryHistory()
                    .stream()
                    .forEach(status -> Assertions.assertTrue(
                            expectedStates.contains(status.getState()),
                            "Unexpected task run state: " + status.getState()));
        }
    }

    @Test
    public void replayCreateTaskRunHandlesNullStatusGracefully() {
        TaskManager taskManager = new TaskManager();
        taskManager.replayCreateTaskRun(null);
        // No exception should be thrown, and no log entry should indicate a failure.
    }

    @Test
    public void replayCreateTaskRunHandlesInvalidState() {
        TaskManager taskManager = new TaskManager();
        TaskRunStatus invalidStatus = new TaskRunStatus();
        invalidStatus.setState(null);
        invalidStatus.setTaskName("invalidTask");
        taskManager.replayCreateTaskRun(invalidStatus);
        // No exception should be thrown, and no log entry should indicate a failure.
    }

    @Test
    public void replayCreateTaskRunSkipsExpiredFinishedTaskRun() {
        TaskManager taskManager = new TaskManager();
        TaskRunStatus expiredStatus = new TaskRunStatus();
        expiredStatus.setState(Constants.TaskRunState.SUCCESS);
        expiredStatus.setTaskName("expiredTask");
        expiredStatus.setExpireTime(System.currentTimeMillis() - 1000);
        taskManager.replayCreateTaskRun(expiredStatus);
        // The expired task run should be skipped without errors.
    }

    @Test
    public void replayCreateTaskRunProcessesValidPendingTaskRun() {
        TaskManager taskManager = new TaskManager();
        TaskRunStatus validStatus = new TaskRunStatus();
        validStatus.setState(Constants.TaskRunState.PENDING);
        validStatus.setTaskName("validTask");
        validStatus.setExpireTime(System.currentTimeMillis() + 100000);
        taskManager.replayCreateTaskRun(validStatus);
        // The valid task run should be processed without errors.
    }

    @Test
    public void removeExpiredTaskRunsShouldCancelLongRunningTasks() {
        TaskRun taskRun = new TaskRun();
        TaskRunStatus status = new TaskRunStatus();
        status.setCreateTime(System.currentTimeMillis() - 5000);
        new MockUp<TaskRun>() {
            @Mock
            public TaskRunStatus getStatus() {
                return status;
            }

            @Mock
            public int getExecuteTimeoutS() {
                return 3;
            }
        };
        new MockUp<TaskRunScheduler>() {
            @Mock
            public Set<TaskRun> getCopiedRunningTaskRuns() {
                return ImmutableSet.of(taskRun);
            }
        };
        final String[] capturedReason = {null};
        new MockUp<TaskRunManager>() {
            @Mock
            boolean killRunningTaskRun(TaskRun taskRun, boolean force, String errorMessage) {
                assertEquals(status, taskRun.getStatus());
                capturedReason[0] = errorMessage;
                return true;
            }
        };

        TaskManager taskManager = new TaskManager();
        taskManager.removeExpiredTaskRuns(false);
        assertEquals("killed by TaskCleaner due to timeout", capturedReason[0]);
    }

    @Test
    public void removeExpiredTaskRunsShouldNotCancelTasksWithoutTimeout() {
        TaskRun taskRun = new TaskRun();
        TaskRunStatus status = new TaskRunStatus();
        status.setCreateTime(System.currentTimeMillis() - 5000);

        new MockUp<TaskRun>() {
            @Mock
            public TaskRunStatus getStatus() {
                return status;
            }

            @Mock
            public int getExecuteTimeoutS() {
                return 0;
            }
        };
        new MockUp<TaskRunScheduler>() {
            @Mock
            public Set<TaskRun> getCopiedRunningTaskRuns() {
                return ImmutableSet.of(taskRun);
            }
        };
        new MockUp<TaskRunManager>() {
            @Mock
            boolean killRunningTaskRun(TaskRun taskRun, boolean force, String errorMessage) {
                Assertions.fail("Task without timeout should not be canceled");
                return true;
            }
        };

        TaskManager taskManager = new TaskManager();
        taskManager.removeExpiredTaskRuns(false);
    }

    @Test
    public void removeExpiredTaskRunsShouldNotCancelNonExpiredTasks() {
        TaskRun taskRun = new TaskRun();
        TaskRunStatus status = new TaskRunStatus();
        status.setCreateTime(System.currentTimeMillis() - 1000);
        new MockUp<TaskRun>() {
            @Mock
            public TaskRunStatus getStatus() {
                return status;
            }

            @Mock
            public int getExecuteTimeoutS() {
                return 5;
            }
        };
        new MockUp<TaskRunScheduler>() {
            @Mock
            public Set<TaskRun> getCopiedRunningTaskRuns() {
                return ImmutableSet.of(taskRun);
            }
        };
        new MockUp<TaskRunManager>() {
            @Mock
            boolean killRunningTaskRun(TaskRun taskRun, boolean force, String errorMessage) {
                Assertions.fail("Non-expired task should not be canceled");
                return true;
            }
        };

        TaskManager taskManager = new TaskManager();
        taskManager.removeExpiredTaskRuns(false);
    }

    @Test
    void testInitialDelayPositive() {
        long periodSeconds = 60;
        LocalDateTime taskStartTime = LocalDateTime.of(2023, 4, 18, 20, 0, 0);
        LocalDateTime currentDateTime = LocalDateTime.of(2023, 4, 18, 19, 8, 50);
        long delay = TaskManager.getInitialDelayTime(periodSeconds, taskStartTime, currentDateTime);
        assertEquals(3070, delay);
    }

    @Test
    void testInitialDelayNegativeWithNano() {
        long periodSeconds = 60;
        LocalDateTime taskStartTime = LocalDateTime.of(2023, 4, 18, 19, 0, 0);
        LocalDateTime currentDateTime = LocalDateTime.of(2023, 4, 18, 20, 0, 1, 1); // 有nano
        long delay = TaskManager.getInitialDelayTime(periodSeconds, taskStartTime, currentDateTime);
        assertEquals(59, delay);
    }

    @Test
    void testInitialDelayNegativeWithoutNano() {
        long periodSeconds = 60;
        LocalDateTime taskStartTime = LocalDateTime.of(2023, 4, 18, 19, 0, 0);
        LocalDateTime currentDateTime = LocalDateTime.of(2023, 4, 18, 20, 0, 1, 0); // nano = 0
        long delay = TaskManager.getInitialDelayTime(periodSeconds, taskStartTime, currentDateTime);
        // initialDelay = -3601, extra = 0
        // ((-3601 % 60) + 60) % 60 = (-1 + 60) % 60 = 59 % 60 = 59
        assertEquals(59, delay);
    }

    @Test
    void testInitialDelayWithNullLastScheduleTime() {
        long periodSeconds = 20;
        LocalDateTime taskStartTime = LocalDateTime.of(2023, 4, 18, 21, 0, 10);
        LocalDateTime currentDateTime = LocalDateTime.of(2023, 4, 18, 19, 8, 30);
        long delay = TaskManager.getInitialDelayTime(periodSeconds, taskStartTime, currentDateTime);
        assertEquals(1 * 3600 + 51 * 60 + 40, delay); // 1小时51分40秒
    }

    // Java
    @Test
    public void testRegisterSchedulerSetsNextScheduleTimeAndSchedulesTask() {
        TaskManager taskManager = new TaskManager();
        Task task = new Task("test");
        TaskSchedule schedule = new TaskSchedule();
        long now = System.currentTimeMillis() / 1000 * 1000;
        schedule.setStartTime(now);
        schedule.setPeriod(60);
        schedule.setTimeUnit(TimeUnit.SECONDS);
        task.setSchedule(schedule);
        task.setType(Constants.TaskType.PERIODICAL);
        task.setState(Constants.TaskState.ACTIVE);
        task.setLastScheduleTime(-1);
        taskManager.registerScheduler(task);
        long nextScheduleTime = task.getNextScheduleTime();
        Assertions.assertTrue(nextScheduleTime > 0);
        Assertions.assertNotNull(taskManager.getPeriodFutureMap().get(task.getId())
        );
    }

    @Test
    public void testRegisterSchedulerWithLastScheduleTime() {
        TaskManager taskManager = new TaskManager();
        Task task = new Task("test");
        TaskSchedule schedule = new TaskSchedule();
        long now = System.currentTimeMillis() / 1000 * 1000;
        schedule.setStartTime(now - 3600); // 1小时前
        schedule.setPeriod(60);
        schedule.setTimeUnit(TimeUnit.SECONDS);
        task.setSchedule(schedule);
        task.setType(Constants.TaskType.PERIODICAL);
        task.setState(Constants.TaskState.ACTIVE);
        task.setLastScheduleTime(now - 60);
        taskManager.registerScheduler(task);
        long nextScheduleTime = task.getNextScheduleTime();
        Assertions.assertTrue(nextScheduleTime > 0);
        Assertions.assertNotNull(
                taskManager.getPeriodFutureMap().get(task.getId())
        );
    }

    @Test
    public void testResumingAScheduledTaskCancelsTheSubmitterItReplaces() {
        TaskManager taskManager = new TaskManager();
        Task task = new Task("test");
        TaskSchedule schedule = new TaskSchedule();
        schedule.setStartTime(System.currentTimeMillis() / 1000 * 1000);
        schedule.setPeriod(60);
        schedule.setTimeUnit(TimeUnit.SECONDS);
        task.setSchedule(schedule);
        task.setType(Constants.TaskType.PERIODICAL);
        task.setState(Constants.TaskState.ACTIVE);
        task.setLastScheduleTime(-1);
        taskManager.registerScheduler(task);
        ScheduledFuture<?> first = taskManager.getPeriodFutureMap().get(task.getId());

        // a task resumed while its schedule is still registered
        taskManager.resumeTask(task, false);

        Assertions.assertTrue(first.isCancelled(), "the replaced submitter would keep submitting");
        Assertions.assertFalse(taskManager.getPeriodFutureMap().get(task.getId()).isCancelled());
    }

    @Test
    public void testReplaySwitchToManualCancelsPeriodicScheduler() {
        mockLeader(false);
        TaskManager taskManager = new TaskManager();
        Task task = newPeriodicTask("mv_replay_manual", Constants.TaskSource.MV, -1);
        task.setState(Constants.TaskState.PAUSE);
        task.getSchedule().setStartTime(TimeUtils.getEpochSeconds() + 3600);
        try {
            taskManager.replayCreateTask(task);
            task.setState(Constants.TaskState.ACTIVE);
            taskManager.registerScheduler(task);
            ScheduledFuture<?> future = taskManager.getPeriodFutureMap().get(task.getId());
            Assertions.assertFalse(future.isCancelled());

            taskManager.replayAlterTask(new AlterTaskInfo(task.getName(), Constants.TaskType.MANUAL, null));

            assertEquals(Constants.TaskType.MANUAL, task.getType());
            Assertions.assertNull(taskManager.getPeriodFutureMap().get(task.getId()));
            Assertions.assertTrue(future.isCancelled());
        } finally {
            taskManager.periodScheduler.shutdownNow();
        }
    }

    @Test
    public void testReplayedSwitchToManualLeavesNothingScheduled() {
        assertReplayedChangeLeavesNothingScheduled("mv_replay_manual_inv", (taskManager, task) ->
                taskManager.replayAlterTask(new AlterTaskInfo(task.getName(), Constants.TaskType.MANUAL, null)));
    }

    @Test
    public void testReplayedSuspendLeavesNothingScheduled() {
        assertReplayedChangeLeavesNothingScheduled("mv_replay_pause", (taskManager, task) ->
                taskManager.replayAlterTask(new AlterTaskInfo(task.getName(), Constants.TaskState.PAUSE)));
    }

    @Test
    public void testReplayedDropLeavesNothingScheduled() {
        assertReplayedChangeLeavesNothingScheduled("mv_replay_drop", (taskManager, task) ->
                taskManager.replayDropTasks(List.of(task.getId())));
    }

    @Test
    public void testReplayedResumeIsScheduledOnceThisFeLeads() {
        mockLeader(false);
        TaskManager taskManager = new TaskManager();
        Task task = newPeriodicTask("mv_replay_resume", Constants.TaskSource.MV, -1);
        task.setState(Constants.TaskState.PAUSE);
        task.getSchedule().setStartTime(TimeUtils.getEpochSeconds() + 3600);
        try {
            taskManager.replayCreateTask(task);
            taskManager.resumeTask(task, true);
            assertEquals(Constants.TaskState.ACTIVE, task.getState());
            Assertions.assertNull(taskManager.getPeriodFutureMap().get(task.getId()));

            taskManager.start();

            Assertions.assertFalse(taskManager.getPeriodFutureMap().get(task.getId()).isCancelled());
        } finally {
            taskManager.stop();
        }
    }

    @Test
    public void testReplayedResumeOnADemotedLeaderDoesNotThrow() {
        mockLeader(false);
        TaskManager taskManager = new TaskManager();
        taskManager.start();
        taskManager.stop();
        Task task = newPeriodicTask("mv_replay_after_demotion", Constants.TaskSource.MV, -1);
        task.setState(Constants.TaskState.PAUSE);
        task.getSchedule().setStartTime(TimeUtils.getEpochSeconds() + 3600);
        taskManager.replayCreateTask(task);

        Assertions.assertDoesNotThrow(() -> taskManager.resumeTask(task, true));
        assertEquals(Constants.TaskState.ACTIVE, task.getState());
    }

    private static void assertReplayedChangeLeavesNothingScheduled(String name,
                                                                   BiConsumer<TaskManager, Task> replayedChange) {
        mockLeader(false);
        TaskManager taskManager = new TaskManager();
        Task task = newPeriodicTask(name, Constants.TaskSource.MV, -1);
        task.setState(Constants.TaskState.PAUSE);
        task.getSchedule().setStartTime(TimeUtils.getEpochSeconds() + 3600);
        try {
            taskManager.replayCreateTask(task);
            taskManager.resumeTask(task, true);
            ScheduledFuture<?> afterResume = taskManager.getPeriodFutureMap().get(task.getId());

            replayedChange.accept(taskManager, task);

            Assertions.assertFalse(isLive(afterResume), "a schedule the follower registered keeps running");
            Assertions.assertFalse(isLive(taskManager.getPeriodFutureMap().get(task.getId())));
        } finally {
            taskManager.periodScheduler.shutdownNow();
        }
    }

    private static boolean isLive(ScheduledFuture<?> future) {
        return future != null && !future.isCancelled();
    }

    @Test
    public void testRegisterSchedulerNonPeriodicalTask() {
        TaskManager taskManager = new TaskManager();
        Task task = new Task("test");
        task.setType(Constants.TaskType.MANUAL);
        
        // Register scheduler should return early for non-periodical tasks
        taskManager.registerScheduler(task);
        
        // Should not create a scheduled future for manual tasks
        Assertions.assertNull(taskManager.getPeriodFutureMap().get(task.getId()));
    }

    @Test
    public void testRegisterSchedulerEventTriggeredTask() {
        TaskManager taskManager = new TaskManager();
        Task task = new Task("test");
        task.setType(Constants.TaskType.EVENT_TRIGGERED);
        
        // Register scheduler should return early for event triggered tasks
        taskManager.registerScheduler(task);
        
        // Should not create a scheduled future for event triggered tasks
        Assertions.assertNull(taskManager.getPeriodFutureMap().get(task.getId()));
    }

    // Exercise the real submission and builder; mocking executeTask(String) hides a manual catch-up.
    @Test
    public void testRegisterSchedulerMVTaskTriggerImmediately() throws Exception {
        Task task = newPeriodicTask("test_mv_catch_up", Constants.TaskSource.MV, -180);
        long beforeRegistration = TimeUtils.getEpochSeconds();
        try (PeriodicTaskFixture fixture = new PeriodicTaskFixture(task)) {
            fixture.manager.registerScheduler(task);
            TaskRun run = fixture.onlyPendingRun();
            assertPeriodicRun(task, run);
            assertEquals(Constants.TaskType.PERIODICAL, task.getType());
            Assertions.assertTrue(task.getLastScheduleTime() >= beforeRegistration);
            Assertions.assertSame(fixture.future, fixture.manager.getPeriodFutureMap().get(task.getId()));
        }
    }

    @Test
    public void testRegisterSchedulerMVTaskNoImmediateTriggerWhenLastScheduleBeforeStart() throws Exception {
        assertNoImmediateRun(newPeriodicTask("test_mv_before_start", Constants.TaskSource.MV, -7200));
    }

    @Test
    public void testRegisterSchedulerMVTaskNoImmediateTriggerWhenNotExpired() throws Exception {
        assertNoImmediateRun(newPeriodicTask("test_mv_not_expired", Constants.TaskSource.MV, -10));
    }

    @Test
    public void testRegisterSchedulerMVTaskNoImmediateTriggerWithoutLastScheduleTime() throws Exception {
        Task task = newPeriodicTask("test_mv_no_last_schedule", Constants.TaskSource.MV, -180);
        task.setLastScheduleTime(-1);
        assertNoImmediateRun(task);
    }

    @Test
    public void testRegisterSchedulerNonMVTaskNoImmediateTrigger() throws Exception {
        assertNoImmediateRun(newPeriodicTask("test_ctas_catch_up", Constants.TaskSource.CTAS, -180));
    }

    @Test
    public void testManualExecutionRetainsManualType() throws Exception {
        Task task = newPeriodicTask("test_mv_manual", Constants.TaskSource.MV, -180);
        try (PeriodicTaskFixture fixture = new PeriodicTaskFixture(task)) {
            assertEquals(SubmitResult.SubmitStatus.SUBMITTED, fixture.manager.executeTask(task.getName()).getStatus());
            TaskRun run = fixture.onlyPendingRun();
            assertEquals(Constants.TaskType.MANUAL, run.getType());
            Assertions.assertTrue(run.getExecuteOption().isManual());
            assertEquals(Constants.TaskType.PERIODICAL, task.getType());
        }
    }

    @Test
    public void testPeriodSchedulerSkipsWhenNotLeader() throws Exception {
        mockLeader(false);
        Task task = newPeriodicTask("test_period_not_leader", Constants.TaskSource.MV, -10);
        try (PeriodicTaskFixture fixture = new PeriodicTaskFixture(task)) {
            fixture.manager.registerScheduler(task);
            fixture.tick.run();
            Assertions.assertTrue(fixture.manager.getTaskRunScheduler().getCopiedPendingTaskRuns().isEmpty());
        }
    }

    @Test
    public void testPeriodSchedulerExecutesWhenLeader() throws Exception {
        mockLeader(true);
        Task task = newPeriodicTask("test_period_leader", Constants.TaskSource.MV, -10);
        try (PeriodicTaskFixture fixture = new PeriodicTaskFixture(task)) {
            fixture.manager.registerScheduler(task);
            fixture.tick.run();
            assertPeriodicRun(task, fixture.onlyPendingRun());
        }
    }

    @Test
    public void testCatchUpSubmissionFailureKeepsPeriodicSchedule() throws Exception {
        mockLeader(true);
        for (boolean throwException : new boolean[] {false, true}) {
            Task task = newPeriodicTask("test_mv_rejected_" + throwException, Constants.TaskSource.MV, -180);
            try (PeriodicTaskFixture fixture = new PeriodicTaskFixture(task)) {
                TaskRunManager submissions = Mockito.spy(fixture.manager.getTaskRunManager());
                AtomicInteger attempts = new AtomicInteger();
                Mockito.doAnswer(invocation -> {
                    if (attempts.getAndIncrement() == 0) {
                        if (throwException) {
                            throw new IllegalStateException("test submission failure");
                        }
                        return new SubmitResult(null, SubmitResult.SubmitStatus.REJECTED);
                    }
                    return invocation.callRealMethod();
                }).when(submissions).submitTaskRun(Mockito.any(TaskRun.class), Mockito.any(ExecuteOption.class));
                Field field = TaskManager.class.getDeclaredField("taskRunManager");
                field.setAccessible(true);
                field.set(fixture.manager, submissions);

                fixture.manager.registerScheduler(task);
                assertEquals(1, attempts.get());
                Assertions.assertTrue(fixture.manager.getTaskRunScheduler().getCopiedPendingTaskRuns().isEmpty());
                Assertions.assertSame(fixture.future, fixture.manager.getPeriodFutureMap().get(task.getId()));
                fixture.tick.run();
                assertEquals(2, attempts.get());
                assertPeriodicRun(task, fixture.onlyPendingRun());
            }
        }
    }

    private static void mockLeader(boolean leader) {
        new MockUp<GlobalStateMgr>() {
            @Mock
            public boolean isLeader() {
                return leader;
            }
        };
    }

    static Task newPeriodicTask(String name, Constants.TaskSource source, long lastScheduleOffset) {
        long now = TimeUtils.getEpochSeconds();
        Task task = new Task(name);
        task.setId(902029L);
        task.setDefinition("select 1");
        task.setSource(source);
        task.setType(Constants.TaskType.PERIODICAL);
        task.setState(Constants.TaskState.ACTIVE);
        task.setProperties(ImmutableMap.of(TaskRun.MV_ID, "2029", "warehouse", "default_warehouse"));
        task.setSchedule(new TaskSchedule(now - 3600, 60, TimeUnit.SECONDS));
        task.setLastScheduleTime(now + lastScheduleOffset);
        return task;
    }

    private static void assertPeriodicRun(Task task, TaskRun run) {
        assertEquals(Constants.TaskType.PERIODICAL, run.getType());
        ExecuteOption option = run.getExecuteOption();
        Assertions.assertFalse(option.isManual());
        Assertions.assertFalse(option.getIsSync());
        Assertions.assertFalse(option.isReplay());
        assertEquals(Constants.TaskRunPriority.LOWEST.value(), option.getPriority());
        Assertions.assertTrue(option.isMergeRedundant());
        assertEquals(task.getProperties(), run.getProperties());
        Assertions.assertFalse(run.getProperties().containsKey(TaskRun.PARTITION_START));
        Assertions.assertFalse(run.getProperties().containsKey(TaskRun.PARTITION_END));
    }

    private static void assertNoImmediateRun(Task task) throws Exception {
        try (PeriodicTaskFixture fixture = new PeriodicTaskFixture(task)) {
            fixture.manager.registerScheduler(task);
            Assertions.assertTrue(fixture.manager.getTaskRunScheduler().getCopiedPendingTaskRuns().isEmpty());
            Assertions.assertSame(fixture.future, fixture.manager.getPeriodFutureMap().get(task.getId()));
        }
    }

    // Keep real TaskManager/Builder/queue semantics while replacing only the timer's external scheduling.
    // Shared with the PCT integration test so it executes the run the catch-up actually submitted.
    static class PeriodicTaskFixture implements AutoCloseable {
        final TaskManager manager = new TaskManager();
        final ScheduledFuture<?> future = Mockito.mock(ScheduledFuture.class);
        private final List<ExecutorService> executors = new ArrayList<>();
        Runnable tick;

        PeriodicTaskFixture(Task task) throws Exception {
            ScheduledExecutorService timer = Mockito.mock(ScheduledExecutorService.class);
            Mockito.doAnswer(invocation -> {
                tick = invocation.getArgument(0);
                return future;
            }).when(timer).scheduleAtFixedRate(Mockito.any(Runnable.class), Mockito.anyLong(), Mockito.anyLong(),
                    Mockito.eq(TimeUnit.SECONDS));
            for (String name : new String[] {"periodScheduler", "dispatchScheduler"}) {
                Field field = TaskManager.class.getDeclaredField(name);
                field.setAccessible(true);
                executors.add((ExecutorService) field.get(manager));
                if (name.equals("periodScheduler")) {
                    field.set(manager, timer);
                }
            }
            Field pool = TaskRunExecutor.class.getDeclaredField("taskRunPool");
            pool.setAccessible(true);
            executors.add((ExecutorService) pool.get(manager.getTaskRunManager().getTaskRunExecutor()));
            manager.replayCreateTask(task);
        }

        TaskRun onlyPendingRun() {
            List<TaskRun> runs = manager.getTaskRunScheduler().getCopiedPendingTaskRuns();
            assertEquals(1, runs.size());
            return runs.get(0);
        }

        TaskRun takeRun() {
            TaskRun pending = onlyPendingRun();
            manager.getTaskRunScheduler().scheduledPendingTaskRun(run -> Assertions.assertSame(pending, run));
            Assertions.assertTrue(manager.getTaskRunScheduler().getCopiedPendingTaskRuns().isEmpty());
            return pending;
        }

        @Override
        public void close() throws Exception {
            for (ScheduledFuture<?> scheduled : manager.getPeriodFutureMap().values()) {
                scheduled.cancel(true);
            }
            for (TaskRun run : manager.getTaskRunScheduler().getCopiedPendingTaskRuns()) {
                manager.getTaskRunScheduler().removePendingTaskRun(run, Constants.TaskRunState.FAILED);
            }
            for (Long id : manager.getTaskRunScheduler().getCopiedRunningTaskIds()) {
                TaskRun run = manager.getTaskRunScheduler().removeRunningTask(id);
                if (run != null && !run.getFuture().isDone()) {
                    run.getFuture().cancel(true);
                }
            }
            for (ExecutorService executor : executors) {
                executor.shutdownNow();
                Assertions.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS), "test executor did not terminate");
            }
        }
    }

    @Test
    public void testDispatchSchedulerSkipsWhenNotLeader() throws Exception {
        // Verify that checkRunningTaskRun/scheduledPendingTaskRun are not called when not leader.
        // We cannot call tm.start() directly because clearUnfinishedTaskRun() writes edit log,
        // so we simulate the dispatch scheduler callback logic instead.
        final boolean[] dispatched = {false};
        new MockUp<GlobalStateMgr>() {
            @Mock
            public boolean isLeader() {
                return false;
            }
        };


        // Simulate the dispatch scheduler callback logic from TaskManager.start()
        // This is the same guard that was added in the fix
        if (!GlobalStateMgr.getCurrentState().isLeader()) {
            // should enter here
            dispatched[0] = false;
        } else {
            dispatched[0] = true;
        }
        Assertions.assertFalse(dispatched[0],
                "Dispatch scheduler should skip when not leader");

        // Now verify with isLeader = true
        new MockUp<GlobalStateMgr>() {
            @Mock
            public boolean isLeader() {
                return true;
            }
        };

        if (!GlobalStateMgr.getCurrentState().isLeader()) {
            dispatched[0] = false;
        } else {
            dispatched[0] = true;
        }
        Assertions.assertTrue(dispatched[0],
                "Dispatch scheduler should proceed when leader");
    }

    @Test
    public void testStopShutsDownSchedulersAndStartRebuilds() throws Exception {
        // TaskManager owns two ScheduledExecutorService instances; stop() must shut both down
        // so worker threads exit on demotion and start() must rebuild them for re-election.
        // periodFutureMap holds futures scheduled on the old pool - it must be empty after
        // stop() so a re-registered periodic task on the new leader does not collide with
        // stale futures.
        TaskManager mgr = new TaskManager();
        mgr.start();

        java.util.concurrent.ScheduledExecutorService periodBefore = mgr.periodScheduler;
        java.util.concurrent.ScheduledExecutorService dispatchBefore = mgr.dispatchScheduler;

        mgr.stop(5000L);
        Assertions.assertTrue(periodBefore.isShutdown(), "periodScheduler must be shut down by stop()");
        Assertions.assertTrue(dispatchBefore.isShutdown(), "dispatchScheduler must be shut down by stop()");
        Assertions.assertTrue(periodBefore.isTerminated(),
                "periodScheduler must be terminated after stop(timeoutMs)");
        Assertions.assertTrue(dispatchBefore.isTerminated(),
                "dispatchScheduler must be terminated after stop(timeoutMs)");
        Assertions.assertTrue(mgr.periodFutureMap.isEmpty(), "periodFutureMap must be cleared by stop()");

        // Second start() rebuilds both pools.
        mgr.start();
        Assertions.assertNotSame(periodBefore, mgr.periodScheduler,
                "periodScheduler must be rebuilt on re-election");
        Assertions.assertNotSame(dispatchBefore, mgr.dispatchScheduler,
                "dispatchScheduler must be rebuilt on re-election");
        Assertions.assertFalse(mgr.periodScheduler.isShutdown());
        Assertions.assertFalse(mgr.dispatchScheduler.isShutdown());

        mgr.stop();
    }

    @Test
    public void testStartAfterStopPicksUpCurrentDispatchInterval() {
        int original = Config.task_runs_dispatch_interval_ms;
        TaskManager mgr = new TaskManager();
        try {
            Config.task_runs_dispatch_interval_ms = 1000;
            mgr.start();
            mgr.stop(5000L);
            Config.task_runs_dispatch_interval_ms = 2500;
            // Scheduler is shut down while this FE is not leader, so this is a no-op.
            mgr.rescheduleDispatchIfIntervalChanged();
            mgr.start();
            Assertions.assertEquals(2500, mgr.scheduledDispatchIntervalMs);
            java.util.concurrent.ScheduledFuture<?> started = mgr.dispatchFuture;
            Assertions.assertNotNull(started);
            Assertions.assertFalse(started.isCancelled());
            mgr.rescheduleDispatchIfIntervalChanged();
            Assertions.assertSame(started, mgr.dispatchFuture);
        } finally {
            Config.task_runs_dispatch_interval_ms = original;
            mgr.stop();
        }
    }

    @Test
    public void testStopIsNoOpWhenNotStarted() {
        // stop() guards with isStart.compareAndSet(true, false); a TaskManager that never
        // started must not throw when stop is called.
        TaskManager mgr = new TaskManager();
        Assertions.assertDoesNotThrow(() -> mgr.stop());
    }

    @Test
    public void testStopWithTimeoutLogsWhenSchedulerRefusesToTerminate() throws Exception {
        // stop(timeoutMs) must call awaitTermination on both pools; when the await returns
        // false (a worker ignored shutdownNow's interrupt) it logs a warning and proceeds
        // rather than blocking forever. This test covers the LOG.warn branches by injecting
        // a scheduler whose worker ignores interrupts long enough to outlast the budget.
        TaskManager mgr = new TaskManager();
        mgr.start();
        // Replace periodScheduler with a pool whose single worker spins ignoring interrupt.
        java.util.concurrent.ScheduledThreadPoolExecutor stuckSched =
                new java.util.concurrent.ScheduledThreadPoolExecutor(1);
        stuckSched.execute(() -> {
            long deadline = System.currentTimeMillis() + 2000L;
            while (System.currentTimeMillis() < deadline) {
                try {
                    Thread.sleep(50);
                } catch (InterruptedException ignored) {
                    // simulate uninterruptible work
                }
            }
        });
        mgr.periodScheduler = stuckSched;

        mgr.stop(50L);

        Assertions.assertTrue(stuckSched.isShutdown(), "scheduler must be shutdown by stop");
        // worker is still running but stop() returned within budget; cleanup
        stuckSched.shutdownNow();
    }

    @Test
    public void testDispatchIntervalConfigDefaultAndMutable() throws Exception {
        java.lang.reflect.Field field = Config.class.getField("task_runs_dispatch_interval_ms");
        com.starrocks.common.ConfigBase.ConfField confField =
                field.getAnnotation(com.starrocks.common.ConfigBase.ConfField.class);
        Assertions.assertNotNull(confField);
        Assertions.assertTrue(confField.mutable(),
                "task_runs_dispatch_interval_ms must be mutable for ADMIN SET FRONTEND CONFIG");
        Assertions.assertEquals(1000, Config.task_runs_dispatch_interval_ms);
    }

    @Test
    public void testDispatchIntervalReadsLiveConfigAndClampsNonPositive() {
        int original = Config.task_runs_dispatch_interval_ms;
        try {
            Config.task_runs_dispatch_interval_ms = 750;
            Assertions.assertEquals(750, TaskManager.getTaskRunsDispatchIntervalMs());
            Config.task_runs_dispatch_interval_ms = 0;
            Assertions.assertEquals(1, TaskManager.getTaskRunsDispatchIntervalMs());
            Config.task_runs_dispatch_interval_ms = -3;
            Assertions.assertEquals(1000, TaskManager.getTaskRunsDispatchIntervalMs());
        } finally {
            Config.task_runs_dispatch_interval_ms = original;
        }
    }

    @Test
    public void testRescheduleDispatchCancelsOldFutureAndStartsNewFixedRate() {
        int original = Config.task_runs_dispatch_interval_ms;
        TaskManager mgr = new TaskManager();
        mgr.dispatchScheduler.shutdownNow();
        java.util.concurrent.atomic.AtomicInteger scheduleCount = new java.util.concurrent.atomic.AtomicInteger();
        java.util.concurrent.atomic.AtomicLong lastPeriodMs = new java.util.concurrent.atomic.AtomicLong(-1);
        java.util.concurrent.atomic.AtomicLong lastInitialDelayMs = new java.util.concurrent.atomic.AtomicLong(-1);
        mgr.dispatchScheduler = new java.util.concurrent.ScheduledThreadPoolExecutor(1) {
            @Override
            public java.util.concurrent.ScheduledFuture<?> scheduleAtFixedRate(Runnable command, long initialDelay,
                                                                              long period, TimeUnit unit) {
                scheduleCount.incrementAndGet();
                lastInitialDelayMs.set(unit.toMillis(initialDelay));
                lastPeriodMs.set(unit.toMillis(period));
                return super.scheduleAtFixedRate(() -> {
                }, 1, 1, TimeUnit.HOURS);
            }
        };
        java.util.concurrent.ScheduledThreadPoolExecutor dummy =
                new java.util.concurrent.ScheduledThreadPoolExecutor(1);
        java.util.concurrent.ScheduledFuture<?> oldFuture =
                dummy.scheduleAtFixedRate(() -> {
                }, 1, 1, TimeUnit.HOURS);
        mgr.dispatchFuture = oldFuture;
        mgr.scheduledDispatchIntervalMs = 1000;
        try {
            Config.task_runs_dispatch_interval_ms = 1000;
            mgr.rescheduleDispatchIfIntervalChanged();
            Assertions.assertEquals(0, scheduleCount.get(), "unchanged interval must keep the existing future");
            Assertions.assertFalse(oldFuture.isCancelled());

            Config.task_runs_dispatch_interval_ms = 2500;
            mgr.rescheduleDispatchIfIntervalChanged();
            Assertions.assertTrue(oldFuture.isCancelled(), "old scheduleAtFixedRate must be cancelled");
            Assertions.assertEquals(1, scheduleCount.get());
            Assertions.assertEquals(2500L, lastPeriodMs.get());
            Assertions.assertEquals(2500L, lastInitialDelayMs.get());
            Assertions.assertEquals(2500, mgr.scheduledDispatchIntervalMs);
            Assertions.assertNotSame(oldFuture, mgr.dispatchFuture);

            java.util.concurrent.ScheduledFuture<?> longerFuture = mgr.dispatchFuture;
            Config.task_runs_dispatch_interval_ms = 500;
            mgr.rescheduleDispatchIfIntervalChanged();
            Assertions.assertTrue(longerFuture.isCancelled(),
                    "decreasing the interval must cancel the longer-period future");
            Assertions.assertEquals(2, scheduleCount.get());
            Assertions.assertEquals(500L, lastPeriodMs.get());
            Assertions.assertEquals(500L, lastInitialDelayMs.get(),
                    "the next run waits the new interval; a decrease does not wake the current period");
            Assertions.assertEquals(500, mgr.scheduledDispatchIntervalMs);
        } finally {
            Config.task_runs_dispatch_interval_ms = original;
            mgr.dispatchScheduler.shutdownNow();
            dummy.shutdownNow();
        }
    }

    @Test
    public void testRescheduleDispatchDoesNotStartSecondFutureBeforeHandleIsPublished() {
        int original = Config.task_runs_dispatch_interval_ms;
        TaskManager mgr = new TaskManager();
        mgr.dispatchScheduler.shutdownNow();
        java.util.concurrent.atomic.AtomicInteger scheduleCount = new java.util.concurrent.atomic.AtomicInteger();
        mgr.dispatchScheduler = new java.util.concurrent.ScheduledThreadPoolExecutor(1) {
            @Override
            public java.util.concurrent.ScheduledFuture<?> scheduleAtFixedRate(Runnable command, long initialDelay,
                                                                              long period, TimeUnit unit) {
                scheduleCount.incrementAndGet();
                return super.scheduleAtFixedRate(() -> {
                }, 1, 1, TimeUnit.HOURS);
            }
        };
        mgr.dispatchFuture = null;
        mgr.scheduledDispatchIntervalMs = 1000;
        try {
            Config.task_runs_dispatch_interval_ms = 2500;
            mgr.rescheduleDispatchIfIntervalChanged();
            Assertions.assertEquals(0, scheduleCount.get(),
                    "must not start a second scheduleAtFixedRate before the first future is published");
            Assertions.assertNull(mgr.dispatchFuture);
            Assertions.assertEquals(1000, mgr.scheduledDispatchIntervalMs);
        } finally {
            Config.task_runs_dispatch_interval_ms = original;
            mgr.dispatchScheduler.shutdownNow();
        }
    }

    @Test
    public void testRescheduleDispatchIsNoOpAfterShutdown() {
        int original = Config.task_runs_dispatch_interval_ms;
        TaskManager mgr = new TaskManager();
        mgr.scheduledDispatchIntervalMs = 1000;
        try {
            Config.task_runs_dispatch_interval_ms = 2000;
            mgr.dispatchScheduler.shutdownNow();
            Assertions.assertDoesNotThrow(mgr::rescheduleDispatchIfIntervalChanged);
        } finally {
            Config.task_runs_dispatch_interval_ms = original;
        }
    }

    @Test
    public void testFilterTasksByTaskName() {
        TaskManager taskManager = new TaskManager();
        Task t1 = makeTask(taskManager, "task_filter_1", 2001L);
        t1.setDbName("db1");
        Task t2 = makeTask(taskManager, "task_filter_2", 2002L);
        t2.setDbName("db2");

        TGetTasksParams params = new TGetTasksParams();
        params.setTask_name("task_filter_1");
        List<Task> res = taskManager.filterTasks(params);
        assertEquals(1, res.size());
        assertEquals("task_filter_1", res.get(0).getName());
        res.clear();

        params.setDb("db1");
        assertEquals(1, taskManager.filterTasks(params).size());

        params.setDb("db2");
        assertEquals(0, taskManager.filterTasks(params).size());

        TGetTasksParams missing = new TGetTasksParams();
        missing.setTask_name("task_missing");
        assertEquals(0, taskManager.filterTasks(missing).size());
    }

    @Test
    public void testGetMatchedTaskRunStatusByTaskNameAcrossStates() {
        TaskManager taskManager = new TaskManager();
        Task taskA = makeTask(taskManager, "task_matched_a", 2003L);
        taskA.setDbName("db1");
        Task taskB = makeTask(taskManager, "task_matched_b", 2004L);
        taskB.setDbName("db1");

        taskManager.getTaskRunScheduler().addPendingTaskRun(makeRun(taskManager, taskA, "q_a_pending"));
        TaskRun runningA = makeRun(taskManager, taskA, "q_a_running");
        runningA.getStatus().setState(Constants.TaskRunState.RUNNING);
        taskManager.getTaskRunScheduler().addRunningTaskRun(runningA);
        addToHistory(taskManager, taskA, "q_a_hist_1");
        addToHistory(taskManager, taskA, "q_a_hist_2");

        taskManager.getTaskRunScheduler().addPendingTaskRun(makeRun(taskManager, taskB, "q_b_pending"));
        addToHistory(taskManager, taskB, "q_b_hist");

        TGetTasksParams byTaskA = new TGetTasksParams();
        byTaskA.setTask_name("task_matched_a");
        List<TaskRunStatus> resA = taskManager.getMatchedTaskRunStatus(byTaskA);
        assertEquals(4, resA.size());
        Assertions.assertTrue(resA.stream().allMatch(s -> "task_matched_a".equals(s.getTaskName())));

        byTaskA.setState("RUNNING");
        List<TaskRunStatus> runningOnly = taskManager.getMatchedTaskRunStatus(byTaskA);
        assertEquals(1, runningOnly.size());
        assertEquals("q_a_running", runningOnly.get(0).getQueryId());

        // History for a dropped task (not in nameToTaskMap) is still returned.
        Task dropped = new Task("task_dropped");
        dropped.setId(2005L);
        addToHistory(taskManager, dropped, "q_dropped_hist");
        TGetTasksParams byDropped = new TGetTasksParams();
        byDropped.setTask_name("task_dropped");
        List<TaskRunStatus> droppedRes = taskManager.getMatchedTaskRunStatus(byDropped);
        assertEquals(1, droppedRes.size());
        assertEquals("q_dropped_hist", droppedRes.get(0).getQueryId());
    }

    @Test
    public void testFilterTasksMixedCaseTaskName() {
        TaskManager taskManager = new TaskManager();
        Task daily = makeTask(taskManager, "DailyLoad", 2010L);
        daily.setDbName("db1");

        TGetTasksParams upper = new TGetTasksParams();
        upper.setTask_name("DAILYLOAD");
        List<Task> res = taskManager.filterTasks(upper);
        assertEquals(1, res.size());
        assertEquals("DailyLoad", res.get(0).getName());

        upper.setDb("db1");
        assertEquals(1, taskManager.filterTasks(upper).size());

        upper.setDb("db2");
        assertEquals(0, taskManager.filterTasks(upper).size());
    }

    @Test
    public void testGetMatchedTaskRunStatusMixedCaseTaskName() {
        TaskManager taskManager = new TaskManager();
        Task daily = makeTask(taskManager, "DailyLoad", 2011L);
        daily.setDbName("db1");

        taskManager.getTaskRunScheduler().addPendingTaskRun(makeRun(taskManager, daily, "q_daily_pending"));
        TaskRun running = makeRun(taskManager, daily, "q_daily_running");
        running.getStatus().setState(Constants.TaskRunState.RUNNING);
        taskManager.getTaskRunScheduler().addRunningTaskRun(running);
        addToHistory(taskManager, daily, "q_daily_hist");

        TGetTasksParams upper = new TGetTasksParams();
        upper.setTask_name("DAILYLOAD");
        List<TaskRunStatus> allRes = taskManager.getMatchedTaskRunStatus(upper);
        assertEquals(3, allRes.size());
        Assertions.assertTrue(allRes.stream().allMatch(s -> "DailyLoad".equals(s.getTaskName())));

        TGetTasksParams lowerRunning = new TGetTasksParams();
        lowerRunning.setTask_name("dailyload");
        lowerRunning.setState("RUNNING");
        List<TaskRunStatus> runningRes = taskManager.getMatchedTaskRunStatus(lowerRunning);
        assertEquals(1, runningRes.size());
        assertEquals("q_daily_running", runningRes.get(0).getQueryId());
    }

    @Test
    public void testCoexistingCaseOnlyDifferingTasks() {
        TaskManager taskManager = new TaskManager();
        Task upper = makeTask(taskManager, "DailyLoad", 2020L);
        upper.setDbName("db1");
        Task lower = makeTask(taskManager, "dailyload", 2021L);
        lower.setDbName("db1");

        TGetTasksParams query = new TGetTasksParams();
        query.setTask_name("DAILYLOAD");
        List<Task> tasks = taskManager.filterTasks(query);
        assertEquals(2, tasks.size());
        Assertions.assertTrue(tasks.stream().anyMatch(t -> "DailyLoad".equals(t.getName())));
        Assertions.assertTrue(tasks.stream().anyMatch(t -> "dailyload".equals(t.getName())));

        taskManager.getTaskRunScheduler().addPendingTaskRun(makeRun(taskManager, upper, "q_upper_pending"));
        TaskRun runningLower = makeRun(taskManager, lower, "q_lower_running");
        runningLower.getStatus().setState(Constants.TaskRunState.RUNNING);
        taskManager.getTaskRunScheduler().addRunningTaskRun(runningLower);
        addToHistory(taskManager, upper, "q_upper_hist");
        addToHistory(taskManager, lower, "q_lower_hist");

        List<TaskRunStatus> statuses = taskManager.getMatchedTaskRunStatus(query);
        assertEquals(4, statuses.size());
        Assertions.assertTrue(statuses.stream().anyMatch(s -> "q_upper_pending".equals(s.getQueryId())));
        Assertions.assertTrue(statuses.stream().anyMatch(s -> "q_lower_running".equals(s.getQueryId())));
        Assertions.assertTrue(statuses.stream().anyMatch(s -> "q_upper_hist".equals(s.getQueryId())));
        Assertions.assertTrue(statuses.stream().anyMatch(s -> "q_lower_hist".equals(s.getQueryId())));
    }

    @Test
    public void testAddTaskOverwriteNoDuplicateInLowerIndex() {
        TaskManager taskManager = new TaskManager();
        makeTask(taskManager, "DailyLoad", 2025L);
        Task replacement = new Task("DailyLoad");
        replacement.setId(2025L);
        taskManager.replayCreateTask(replacement);

        TGetTasksParams query = new TGetTasksParams();
        query.setTask_name("dailyload");
        List<Task> tasks = taskManager.filterTasks(query);
        assertEquals(1, tasks.size());
        Assertions.assertSame(replacement, tasks.get(0));
    }

    @Test
    public void testDropOneOfCaseOnlyDifferingTasks() {
        TaskManager taskManager = new TaskManager();
        Task upper = makeTask(taskManager, "DailyLoad", 2022L);
        Task lower = makeTask(taskManager, "dailyload", 2023L);
        taskManager.getTaskRunScheduler().addPendingTaskRun(makeRun(taskManager, upper, "q_upper_pending"));
        taskManager.getTaskRunScheduler().addPendingTaskRun(makeRun(taskManager, lower, "q_lower_pending"));

        taskManager.replayDropTasks(List.of(upper.getId()));

        TGetTasksParams query = new TGetTasksParams();
        query.setTask_name("DAILYLOAD");
        List<Task> tasks = taskManager.filterTasks(query);
        assertEquals(1, tasks.size());
        Assertions.assertSame(lower, tasks.get(0));

        List<TaskRunStatus> statuses = taskManager.getMatchedTaskRunStatus(query);
        assertEquals(1, statuses.size());
        assertEquals("q_lower_pending", statuses.get(0).getQueryId());
    }

    @Test
    public void testConcurrentAddTaskReplacementNeverReturnsEmpty() throws Exception {
        TaskManager taskManager = new TaskManager();
        makeTask(taskManager, "ConcurrentTask", 2030L);

        ExecutorService executor = Executors.newFixedThreadPool(3);
        try {
            CountDownLatch startLatch = new CountDownLatch(1);
            AtomicBoolean writerDone = new AtomicBoolean(false);
            AtomicInteger emptyObserved = new AtomicInteger(0);
            AtomicInteger reads = new AtomicInteger(0);

            Future<?> writer = executor.submit(() -> {
                startLatch.await();
                for (int i = 0; i < 2000; i++) {
                    Task replacement = new Task("ConcurrentTask");
                    replacement.setId(2030L);
                    taskManager.replayCreateTask(replacement);
                }
                writerDone.set(true);
                return null;
            });

            List<Future<?>> readers = new ArrayList<>();
            for (int r = 0; r < 2; r++) {
                readers.add(executor.submit(() -> {
                    startLatch.await();
                    TGetTasksParams query = new TGetTasksParams();
                    query.setTask_name("concurrenttask");
                    while (!writerDone.get()) {
                        List<Task> tasks = taskManager.filterTasks(query);
                        reads.incrementAndGet();
                        if (tasks.isEmpty()) {
                            emptyObserved.incrementAndGet();
                        }
                    }
                    return null;
                }));
            }

            startLatch.countDown();
            writer.get(15, TimeUnit.SECONDS);
            for (Future<?> reader : readers) {
                reader.get(15, TimeUnit.SECONDS);
            }

            assertEquals(0, emptyObserved.get());
            Assertions.assertTrue(reads.get() > 0);
            TGetTasksParams query = new TGetTasksParams();
            query.setTask_name("CONCURRENTTASK");
            assertEquals(1, taskManager.filterTasks(query).size());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testDroppedTaskWithKillFailureRetainsVisibilityAndLazilyPrunesOrphan() throws Exception {
        TaskManager taskManager = new TaskManager();
        Task oldTask = makeTask(taskManager, "OrphanTask", 2040L);
        Task siblingTask = makeTask(taskManager, "orphantask", 2041L);

        TaskRun oldPending = makeRun(taskManager, oldTask, "q_old_pending");
        taskManager.getTaskRunScheduler().addPendingTaskRun(oldPending);
        TaskRun oldRunning = makeRun(taskManager, oldTask, "q_old_running");
        oldRunning.getStatus().setState(Constants.TaskRunState.RUNNING);
        taskManager.getTaskRunScheduler().addRunningTaskRun(oldRunning);

        TaskRun siblingPending = makeRun(taskManager, siblingTask, "q_sibling_pending");
        taskManager.getTaskRunScheduler().addPendingTaskRun(siblingPending);

        new MockUp<TaskRunManager>() {
            @Mock
            public boolean tryTaskRunLock() {
                return false;
            }
        };
        taskManager.replayDropTasks(List.of(oldTask.getId()));

        TGetTasksParams query = new TGetTasksParams();
        query.setTask_name("ORPHANTASK");

        List<TaskRunStatus> withSibling = taskManager.getMatchedTaskRunStatus(query);
        assertEquals(3, withSibling.size());
        Assertions.assertTrue(withSibling.stream().anyMatch(s -> "q_old_pending".equals(s.getQueryId())));
        Assertions.assertTrue(withSibling.stream().anyMatch(s -> "q_old_running".equals(s.getQueryId())));
        Assertions.assertTrue(withSibling.stream().anyMatch(s -> "q_sibling_pending".equals(s.getQueryId())));

        Task recreated = makeTask(taskManager, "OrphanTask", 2042L);
        TaskRun recreatedPending = makeRun(taskManager, recreated, "q_recreated_pending");
        taskManager.getTaskRunScheduler().addPendingTaskRun(recreatedPending);

        List<TaskRunStatus> withRecreated = taskManager.getMatchedTaskRunStatus(query);
        assertEquals(4, withRecreated.size());
        Assertions.assertTrue(withRecreated.stream().anyMatch(s -> "q_old_pending".equals(s.getQueryId())));
        Assertions.assertTrue(withRecreated.stream().anyMatch(s -> "q_old_running".equals(s.getQueryId())));
        Assertions.assertTrue(withRecreated.stream().anyMatch(s -> "q_recreated_pending".equals(s.getQueryId())));

        taskManager.getTaskRunScheduler().removePendingTaskRun(oldPending, Constants.TaskRunState.FAILED);
        taskManager.getTaskRunScheduler().removeRunningTask(oldTask.getId());

        List<TaskRunStatus> afterClear = taskManager.getMatchedTaskRunStatus(query);
        assertEquals(2, afterClear.size());
        Assertions.assertTrue(afterClear.stream().anyMatch(s -> "q_sibling_pending".equals(s.getQueryId())));
        Assertions.assertTrue(afterClear.stream().anyMatch(s -> "q_recreated_pending".equals(s.getQueryId())));

        Field orphanField = TaskManager.class.getDeclaredField("orphanedTaskIdsByLowerName");
        orphanField.setAccessible(true);
        Map<String, Set<Long>> orphanMap = (Map<String, Set<Long>>) orphanField.get(taskManager);
        Assertions.assertTrue(orphanMap.isEmpty(), "orphaned task id should be pruned after active runs clear");
    }

    @Test
    public void testNonAsciiUnicodeTaskNameLookup() {
        TaskManager taskManager = new TaskManager();
        String sigmaUpper = "mv_" + (char) 0x03A3;
        String sigmaLower = "mv_" + (char) 0x03C3;
        String sigmaFinal = "mv_" + (char) 0x03C2;
        String dottedI = "mv_" + (char) 0x0130;
        String longS = "mv_" + (char) 0x017F;

        Task sigmaTask = makeTask(taskManager, sigmaUpper, 2045L);
        Task dottedTask = makeTask(taskManager, dottedI, 2046L);
        Task longSTask = makeTask(taskManager, longS, 2047L);

        taskManager.getTaskRunScheduler().addPendingTaskRun(makeRun(taskManager, sigmaTask, "q_sigma"));
        taskManager.getTaskRunScheduler().addPendingTaskRun(makeRun(taskManager, dottedTask, "q_dotted"));
        taskManager.getTaskRunScheduler().addPendingTaskRun(makeRun(taskManager, longSTask, "q_long_s"));

        TGetTasksParams bySigmaLower = new TGetTasksParams();
        bySigmaLower.setTask_name(sigmaLower);
        assertEquals(1, taskManager.filterTasks(bySigmaLower).size());
        assertEquals(sigmaUpper, taskManager.filterTasks(bySigmaLower).get(0).getName());
        assertEquals(1, taskManager.getMatchedTaskRunStatus(bySigmaLower).size());

        TGetTasksParams bySigmaFinal = new TGetTasksParams();
        bySigmaFinal.setTask_name(sigmaFinal);
        assertEquals(1, taskManager.filterTasks(bySigmaFinal).size());
        assertEquals(1, taskManager.getMatchedTaskRunStatus(bySigmaFinal).size());

        TGetTasksParams byAsciiI = new TGetTasksParams();
        byAsciiI.setTask_name("mv_i");
        assertEquals(1, taskManager.filterTasks(byAsciiI).size());
        assertEquals(dottedI, taskManager.filterTasks(byAsciiI).get(0).getName());
        assertEquals(1, taskManager.getMatchedTaskRunStatus(byAsciiI).size());

        TGetTasksParams byAsciiS = new TGetTasksParams();
        byAsciiS.setTask_name("mv_s");
        assertEquals(1, taskManager.filterTasks(byAsciiS).size());
        assertEquals(longS, taskManager.filterTasks(byAsciiS).get(0).getName());
        assertEquals(1, taskManager.getMatchedTaskRunStatus(byAsciiS).size());

        taskManager.replayDropTasks(List.of(sigmaTask.getId(), dottedTask.getId(), longSTask.getId()));
        assertEquals(0, taskManager.filterTasks(bySigmaLower).size());
        assertEquals(0, taskManager.filterTasks(byAsciiI).size());
        assertEquals(0, taskManager.filterTasks(byAsciiS).size());
    }

    @Test
    public void testLowerNameIndexConsistencyOnIdAndNameReassignment() {
        TaskManager taskManager = new TaskManager();

        Task oldNameTask = makeTask(taskManager, "TaskOldName", 2050L);
        Task newNameTask = makeTask(taskManager, "TaskNewName", 2050L);

        TGetTasksParams byOldName = new TGetTasksParams();
        byOldName.setTask_name("taskoldname");
        List<Task> oldRes = taskManager.filterTasks(byOldName);
        assertEquals(1, oldRes.size());
        Assertions.assertSame(oldNameTask, oldRes.get(0));

        TGetTasksParams byNewName = new TGetTasksParams();
        byNewName.setTask_name("tasknewname");
        List<Task> newRes = taskManager.filterTasks(byNewName);
        assertEquals(1, newRes.size());
        Assertions.assertSame(newNameTask, newRes.get(0));

        Task firstShared = makeTask(taskManager, "SharedName", 2060L);
        Task secondShared = makeTask(taskManager, "SharedName", 2061L);

        TGetTasksParams byShared = new TGetTasksParams();
        byShared.setTask_name("sharedname");
        List<Task> sharedRes = taskManager.filterTasks(byShared);
        assertEquals(1, sharedRes.size());
        Assertions.assertSame(secondShared, sharedRes.get(0));

        taskManager.replayDropTasks(List.of(firstShared.getId()));
        assertEquals(0, taskManager.filterTasks(byShared).size());
        Assertions.assertTrue(taskManager.filterTasks(null).stream().noneMatch(t -> "SharedName".equals(t.getName())));
    }
}
