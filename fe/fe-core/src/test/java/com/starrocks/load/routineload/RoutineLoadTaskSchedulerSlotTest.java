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

package com.starrocks.load.routineload;

import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.starrocks.common.Config;
import com.starrocks.common.InternalErrorCode;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.WarehouseManager;
import com.starrocks.thrift.TRoutineLoadTask;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * BE task slot accounting of the routine load task scheduler when a job is stopped while one of its tasks is being
 * scheduled. RoutineLoadTaskSchedulerTest mocks every RoutineLoadMgr, so these tests live here and count the slots
 * of a real one.
 */
public class RoutineLoadTaskSchedulerSlotTest {

    private static final long NODE_ID = 10001L;
    private static final long JOB_ID = 1L;
    private static final long OTHER_JOB_ID = 2L;

    private RoutineLoadMgr originalRoutineLoadMgr;
    private RoutineLoadMgr routineLoadMgr;

    @BeforeEach
    public void setUp() {
        UtFrameUtils.setUpForPersistTest();
        originalRoutineLoadMgr = GlobalStateMgr.getCurrentState().getRoutineLoadMgr();
        routineLoadMgr = new RoutineLoadMgr();
        // a job releases the slots of its tasks through the global RoutineLoadMgr
        GlobalStateMgr.getCurrentState().setRoutineLoadMgr(routineLoadMgr);
        // one alive node that runs no task yet
        routineLoadMgr.getNodeTasksNum().put(NODE_ID, 0);
        routineLoadMgr.getNodeToJobs(WarehouseManager.DEFAULT_WAREHOUSE_ID).put(NODE_ID, Sets.newHashSet());
    }

    @AfterEach
    public void tearDown() {
        GlobalStateMgr.getCurrentState().setRoutineLoadMgr(originalRoutineLoadMgr);
        UtFrameUtils.tearDownForPersisTest();
    }

    // Adds a RUNNING job whose only task waits to be scheduled, and returns the task.
    private KafkaTaskInfo addRunningJobWithTask(long jobId) {
        KafkaRoutineLoadJob job = new KafkaRoutineLoadJob(jobId, "job" + jobId, 1L, 1L, null, "topic1");
        job.state = RoutineLoadJob.JobState.RUNNING;
        Map<Integer, Long> partitionIdToOffset = Maps.newHashMap();
        partitionIdToOffset.put(0, 100L);
        KafkaTaskInfo task = new KafkaTaskInfo(UUIDUtil.genUUID(), job, 20000, System.currentTimeMillis(),
                partitionIdToOffset, Config.routine_load_task_timeout_second * 1000L);
        job.routineLoadTaskInfoList.add(task);
        Map<Long, RoutineLoadJob> idToRoutineLoadJob = Deencapsulation.getField(routineLoadMgr, "idToRoutineLoadJob");
        idToRoutineLoadJob.put(jobId, job);
        return task;
    }

    private int tasksOnNode() {
        return routineLoadMgr.getNodeTasksNum().get(NODE_ID);
    }

    private static void stop(RoutineLoadJob job) throws StarRocksException {
        job.updateState(RoutineLoadJob.JobState.STOPPED,
                new ErrorReason(InternalErrorCode.MANUAL_STOP_ERR, "stopped by user"));
    }

    // Stops the job from another thread and returns once that thread waits for the job lock or has stopped the job.
    // Called while the scheduler hands over or gives back a slot: with the job lock held there, the STOP has to wait
    // until the slot change is complete.
    private static Thread stopFromAnotherThread(RoutineLoadJob job, AtomicReference<Throwable> error) {
        Thread stopper = new Thread(() -> {
            try {
                stop(job);
            } catch (Throwable t) {
                error.set(t);
            }
        }, "routine-load-job-stopper");
        stopper.start();
        Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> job.lock.hasQueuedThreads() || !stopper.isAlive());
        return stopper;
    }

    /**
     * A STOP while the scheduler asks the source for new data drops the task from its job before the task holds a
     * slot, so the job releases nothing. A slot the scheduler took for the task after that would never be released.
     */
    @Test
    public void testStopWhileCheckingSourceTakesNoSlot() throws Exception {
        KafkaTaskInfo task = addRunningJobWithTask(JOB_ID);
        RoutineLoadJob job = task.getJob();
        AtomicBoolean txnBegun = new AtomicBoolean(false);
        new MockUp<KafkaTaskInfo>() {
            @Mock
            public boolean readyToExecute() throws StarRocksException {
                stop(job);
                return true;
            }

            @Mock
            public TRoutineLoadTask createRoutineLoadTask() {
                return new TRoutineLoadTask();
            }
        };
        new MockUp<RoutineLoadTaskInfo>() {
            @Mock
            public void beginTxn() {
                txnBegun.set(true);
            }
        };

        new RoutineLoadTaskScheduler(routineLoadMgr).scheduleOneTask(task);

        Assertions.assertEquals(RoutineLoadJob.JobState.STOPPED, job.getState());
        Assertions.assertEquals(0, tasksOnNode(), "a task dropped by STOP must leave no slot taken");
        Assertions.assertFalse(txnBegun.get(), "a task dropped by STOP must not begin a txn");
    }

    /**
     * A STOP after the task took its slot releases the slot with the task. When the task then fails to begin its
     * txn, the scheduler must not release the slot again: the node would count one task less than it runs.
     */
    @Test
    public void testStopThenBeginTxnFailureReleasesSlotOnce() {
        // another job's task runs on the node, so a second release shows as a missing task
        routineLoadMgr.getNodeTasksNum().put(NODE_ID, 1);
        routineLoadMgr.getNodeToJobs(WarehouseManager.DEFAULT_WAREHOUSE_ID).get(NODE_ID).add(OTHER_JOB_ID);
        KafkaTaskInfo task = addRunningJobWithTask(JOB_ID);
        RoutineLoadJob job = task.getJob();
        AtomicInteger tasksOnNodeAtBeginTxn = new AtomicInteger(-1);
        new MockUp<KafkaTaskInfo>() {
            @Mock
            public boolean readyToExecute() {
                return true;
            }
        };
        new MockUp<RoutineLoadTaskInfo>() {
            @Mock
            public void beginTxn() throws Exception {
                tasksOnNodeAtBeginTxn.set(tasksOnNode());
                stop(job);
                throw new Exception("failed to begin txn");
            }
        };

        RoutineLoadTaskScheduler scheduler = new RoutineLoadTaskScheduler(routineLoadMgr);
        Assertions.assertThrows(Exception.class, () -> scheduler.scheduleOneTask(task));

        Assertions.assertEquals(2, tasksOnNodeAtBeginTxn.get(), "the task holds a slot when it begins its txn");
        Assertions.assertEquals(RoutineLoadJob.JobState.STOPPED, job.getState());
        Assertions.assertEquals(1, tasksOnNode(), "the slot STOP released must not be released again");
    }

    /**
     * Without a STOP, a task that fails to begin its txn releases its slot once and pauses its job.
     */
    @Test
    public void testBeginTxnFailureReleasesSlotAndPausesJob() {
        KafkaTaskInfo task = addRunningJobWithTask(JOB_ID);
        RoutineLoadJob job = task.getJob();
        new MockUp<KafkaTaskInfo>() {
            @Mock
            public boolean readyToExecute() {
                return true;
            }
        };
        new MockUp<RoutineLoadTaskInfo>() {
            @Mock
            public void beginTxn() throws Exception {
                throw new Exception("failed to begin txn");
            }
        };

        RoutineLoadTaskScheduler scheduler = new RoutineLoadTaskScheduler(routineLoadMgr);
        Exception e = Assertions.assertThrows(Exception.class, () -> scheduler.scheduleOneTask(task));

        Assertions.assertEquals("failed to begin txn", e.getMessage());
        Assertions.assertEquals(RoutineLoadJob.JobState.PAUSED, job.getState());
        Assertions.assertEquals(0, tasksOnNode());
        Assertions.assertEquals(RoutineLoadTaskInfo.INVALID_BE_ID, task.getBeId());
    }

    /**
     * A scheduled task holds its slot until its job drops it, and a STOP then releases it.
     */
    @Test
    public void testScheduledTaskHoldsSlotUntilStop() throws Exception {
        KafkaTaskInfo task = addRunningJobWithTask(JOB_ID);
        RoutineLoadJob job = task.getJob();
        new MockUp<KafkaTaskInfo>() {
            @Mock
            public boolean readyToExecute() {
                return true;
            }

            @Mock
            public TRoutineLoadTask createRoutineLoadTask() {
                return new TRoutineLoadTask();
            }
        };
        new MockUp<RoutineLoadTaskInfo>() {
            @Mock
            public void beginTxn() {
            }
        };

        // NODE_ID is no real backend, so sending the task fails, and the scheduler counts that as submitted
        new RoutineLoadTaskScheduler(routineLoadMgr).scheduleOneTask(task);

        Assertions.assertTrue(task.isRunning());
        Assertions.assertEquals(NODE_ID, task.getBeId());
        Assertions.assertEquals(1, tasksOnNode());

        stop(job);
        Assertions.assertEquals(0, tasksOnNode());
    }

    /**
     * A STOP that comes while the scheduler hands the slot to the task waits for the job lock, so it finds the slot on
     * the task and releases it. If the hand-over ran outside the lock, the STOP would drop the task before its beId is
     * set, and the slot would stay taken.
     */
    @Test
    public void testStopDuringSlotHandOverReleasesSlot() throws Exception {
        KafkaTaskInfo task = addRunningJobWithTask(JOB_ID);
        RoutineLoadJob job = task.getJob();
        AtomicReference<Thread> stopper = new AtomicReference<>();
        AtomicReference<Throwable> stopError = new AtomicReference<>();
        new MockUp<KafkaTaskInfo>() {
            @Mock
            public boolean readyToExecute() {
                return true;
            }

            @Mock
            public TRoutineLoadTask createRoutineLoadTask() {
                return new TRoutineLoadTask();
            }
        };
        new MockUp<RoutineLoadTaskInfo>() {
            @Mock
            public void beginTxn() {
            }

            @Mock
            public void setBeId(Invocation invocation, long beId) {
                if (beId == NODE_ID && stopper.get() == null) {
                    stopper.set(stopFromAnotherThread(job, stopError));
                }
                invocation.proceed(beId);
            }
        };

        new RoutineLoadTaskScheduler(routineLoadMgr).scheduleOneTask(task);
        stopper.get().join(10000);

        Assertions.assertNull(stopError.get());
        Assertions.assertEquals(RoutineLoadJob.JobState.STOPPED, job.getState());
        Assertions.assertEquals(0, tasksOnNode(), "STOP must find the slot handed to the task and release it");
    }

    /**
     * A STOP that comes while the scheduler gives back the slot of a task that failed to begin its txn waits for the
     * job lock, so it finds the task without a slot and does not release it again. If the slot were given back and
     * the beId cleared outside the lock, the STOP would release the slot a second time. Another job's task keeps the
     * node's count above zero, so the second release shows.
     */
    @Test
    public void testStopDuringFailedTaskSlotReleaseReleasesOnce() throws Exception {
        routineLoadMgr.getNodeTasksNum().put(NODE_ID, 1);
        routineLoadMgr.getNodeToJobs(WarehouseManager.DEFAULT_WAREHOUSE_ID).get(NODE_ID).add(OTHER_JOB_ID);
        KafkaTaskInfo task = addRunningJobWithTask(JOB_ID);
        RoutineLoadJob job = task.getJob();
        AtomicReference<Thread> stopper = new AtomicReference<>();
        AtomicReference<Throwable> stopError = new AtomicReference<>();
        new MockUp<KafkaTaskInfo>() {
            @Mock
            public boolean readyToExecute() {
                return true;
            }
        };
        new MockUp<RoutineLoadTaskInfo>() {
            @Mock
            public void beginTxn() throws Exception {
                throw new Exception("failed to begin txn");
            }

            @Mock
            public void setBeId(Invocation invocation, long beId) {
                // the slot has just been given back, and the beId is about to be cleared
                if (beId == RoutineLoadTaskInfo.INVALID_BE_ID && stopper.get() == null) {
                    stopper.set(stopFromAnotherThread(job, stopError));
                }
                invocation.proceed(beId);
            }
        };

        RoutineLoadTaskScheduler scheduler = new RoutineLoadTaskScheduler(routineLoadMgr);
        // the job is paused for the failure and then stopped, or stopped first and then not paused
        Assertions.assertThrows(Exception.class, () -> scheduler.scheduleOneTask(task));
        stopper.get().join(10000);

        Assertions.assertNull(stopError.get());
        Assertions.assertEquals(RoutineLoadJob.JobState.STOPPED, job.getState());
        Assertions.assertEquals(1, tasksOnNode(), "the slot given back after the failure must not be released again");
    }
}
