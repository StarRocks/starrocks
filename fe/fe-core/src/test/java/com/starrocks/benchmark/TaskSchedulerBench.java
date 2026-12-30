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

import com.google.common.collect.Maps;
import com.starrocks.common.Config;
import com.starrocks.scheduler.Constants;
import com.starrocks.scheduler.ExecuteOption;
import com.starrocks.scheduler.Task;
import com.starrocks.scheduler.TaskManager;
import com.starrocks.scheduler.TaskRun;
import com.starrocks.scheduler.TaskRunBuilder;
import com.starrocks.scheduler.TaskRunScheduler;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MVTestBase;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.RunnerException;

/**
 * JMH benchmark of the task run scheduler: submit {@code TASK_NUM} task runs, with different or the same task ids,
 * mergeable or not, and wait until none is pending or running. Run {@link #main} from the IDE with the fe-core test
 * classpath.
 *
 * <p>This is not a unit test and must not get {@code @Test} methods: JMH generates subclasses of this class, and the
 * FE UT run would execute every one of them.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@Fork(1)
@Warmup(iterations = 1)
@Measurement(iterations = 1)
public class TaskSchedulerBench extends MVTestBase {

    // private static final int TASK_NUM = Config.task_runs_queue_length;
    private static final int TASK_NUM = 10;

    public static void main(String[] args) throws RunnerException {
        MockedClusterBenchRunner.run(TaskSchedulerBench.class);
    }

    @Setup(Level.Trial)
    public void setUpTrial() throws Exception {
        // The FE's own async-profiler sampling would add to the measured time, and it can crash the forked JVM on macOS
        Config.proc_profile_cpu_enable = false;
        MVTestBase.beforeClass();
        Config.task_runs_concurrency = TASK_NUM;
        LOG.info("prepared {} tasks", TASK_NUM);
    }

    @TearDown(Level.Trial)
    public void tearDownTrial() throws Exception {
        MVTestBase.tearDown();
    }

    @Setup(Level.Iteration)
    public void setUpIteration() {
        starRocksAssert.getCtx().getSessionVariable().setEnableQueryDump(false);
    }

    private static ExecuteOption makeExecuteOption(boolean isMergeRedundant, boolean isSync) {
        ExecuteOption executeOption = new ExecuteOption(Constants.TaskRunPriority.LOWEST.value(), isMergeRedundant,
                Maps.newHashMap());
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

    @Benchmark
    public void testTaskSchedulerWithDifferentTaskIds() {
        TaskManager tm = GlobalStateMgr.getCurrentState().getTaskManager();
        TaskRunScheduler taskRunScheduler = tm.getTaskRunScheduler();
        for (int i = 0; i < TASK_NUM; i++) {
            Task task = new Task("test");
            task.setDefinition("select 1");
            TaskRun taskRun = makeTaskRun(i, task, makeExecuteOption(true, false));
            tm.getTaskRunManager().submitTaskRun(taskRun, taskRun.getExecuteOption());
        }
        long pendingTaskRunsCount = taskRunScheduler.getPendingQueueCount();
        long runningTaskRunsCount = taskRunScheduler.getRunningTaskCount();

        while (pendingTaskRunsCount != 0 || runningTaskRunsCount != 0) {
            pendingTaskRunsCount = taskRunScheduler.getPendingQueueCount();
            runningTaskRunsCount = taskRunScheduler.getRunningTaskCount();
        }
    }

    @Benchmark
    public void testTaskSchedulerWithSameTaskIdsAndMergeable() {
        TaskManager tm = GlobalStateMgr.getCurrentState().getTaskManager();
        TaskRunScheduler taskRunScheduler = tm.getTaskRunScheduler();
        for (int i = 0; i < TASK_NUM; i++) {
            Task task = new Task("test");
            task.setDefinition("select 1");
            TaskRun taskRun = makeTaskRun(1, task, makeExecuteOption(true, false));
            tm.getTaskRunManager().submitTaskRun(taskRun, taskRun.getExecuteOption());
        }
        long pendingTaskRunsCount = taskRunScheduler.getPendingQueueCount();
        long runningTaskRunsCount = taskRunScheduler.getRunningTaskCount();

        while (pendingTaskRunsCount != 0 || runningTaskRunsCount != 0) {
            pendingTaskRunsCount = taskRunScheduler.getPendingQueueCount();
            runningTaskRunsCount = taskRunScheduler.getRunningTaskCount();
        }
    }

    @Benchmark
    public void testTaskSchedulerWithSameTaskIdsAndNoMergeable() {
        TaskManager tm = GlobalStateMgr.getCurrentState().getTaskManager();
        TaskRunScheduler taskRunScheduler = tm.getTaskRunScheduler();
        for (int i = 0; i < TASK_NUM; i++) {
            Task task = new Task("test");
            task.setDefinition("select 1");
            TaskRun taskRun = makeTaskRun(1, task, makeExecuteOption(false, false));
            tm.getTaskRunManager().submitTaskRun(taskRun, taskRun.getExecuteOption());
        }
        long pendingTaskRunsCount = taskRunScheduler.getPendingQueueCount();
        long runningTaskRunsCount = taskRunScheduler.getRunningTaskCount();

        while (pendingTaskRunsCount != 0 || runningTaskRunsCount != 0) {
            pendingTaskRunsCount = taskRunScheduler.getPendingQueueCount();
            runningTaskRunsCount = taskRunScheduler.getRunningTaskCount();
        }
    }
}
