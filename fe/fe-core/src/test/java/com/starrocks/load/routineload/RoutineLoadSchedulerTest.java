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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/test/java/org/apache/doris/load/routineload/RoutineLoadSchedulerTest.java

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.load.routineload;

import com.google.common.base.Defaults;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.common.reflect.Reflection;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.common.DdlException;
import com.starrocks.common.LoadException;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.load.RoutineLoadDesc;
import com.starrocks.planner.StreamLoadPlanner;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TResourceInfo;
import mockit.Expectations;
import mockit.Injectable;
import mockit.Mocked;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.async.AsyncLoggerConfig;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class RoutineLoadSchedulerTest {

    @Mocked
    ConnectContext connectContext;
    @Mocked
    TResourceInfo tResourceInfo;

    @Test
    public void testNormalRunOneCycle(@Mocked GlobalStateMgr globalStateMgr,
                                      @Injectable RoutineLoadMgr routineLoadManager,
                                      @Injectable SystemInfoService systemInfoService,
                                      @Injectable Database database,
                                      @Injectable RoutineLoadDesc routineLoadDesc,
                                      @Mocked StreamLoadPlanner planner,
                                      @Injectable OlapTable olapTable)
            throws LoadException, MetaNotFoundException {
        List<Long> beIds = Lists.newArrayList();
        beIds.add(1L);
        beIds.add(2L);

        List<Integer> partitions = Lists.newArrayList();
        partitions.add(100);
        partitions.add(200);
        partitions.add(300);

        RoutineLoadTaskScheduler routineLoadTaskScheduler = new RoutineLoadTaskScheduler(routineLoadManager);
        Deencapsulation.setField(globalStateMgr, "routineLoadTaskScheduler", routineLoadTaskScheduler);

        KafkaRoutineLoadJob kafkaRoutineLoadJob = new KafkaRoutineLoadJob(1L, "test", 1L, 1L,
                "xxx", "test");
        Deencapsulation.setField(kafkaRoutineLoadJob, "state", RoutineLoadJob.JobState.NEED_SCHEDULE);
        List<RoutineLoadJob> routineLoadJobList = new ArrayList<>();
        routineLoadJobList.add(kafkaRoutineLoadJob);

        Deencapsulation.setField(kafkaRoutineLoadJob, "customKafkaPartitions", partitions);
        Deencapsulation.setField(kafkaRoutineLoadJob, "desireTaskConcurrentNum", 3);

        new Expectations() {
            {
                globalStateMgr.getRoutineLoadMgr();
                minTimes = 0;
                result = routineLoadManager;
                routineLoadManager.getRoutineLoadJobByState(Sets.newHashSet(RoutineLoadJob.JobState.NEED_SCHEDULE));
                minTimes = 0;
                result = routineLoadJobList;
                systemInfoService.getBackendIds(true);
                minTimes = 0;
                result = beIds;
                routineLoadManager.getSizeOfIdToRoutineLoadTask();
                minTimes = 0;
                result = 1;
            }
        };

        RoutineLoadScheduler routineLoadScheduler = new RoutineLoadScheduler();
        Deencapsulation.setField(routineLoadScheduler, "routineLoadManager", routineLoadManager);
        routineLoadScheduler.runAfterLeaseValid();

        List<RoutineLoadTaskInfo> routineLoadTaskInfoList =
                Deencapsulation.getField(kafkaRoutineLoadJob, "routineLoadTaskInfoList");
        for (RoutineLoadTaskInfo routineLoadTaskInfo : routineLoadTaskInfoList) {
            KafkaTaskInfo kafkaTaskInfo = (KafkaTaskInfo) routineLoadTaskInfo;
            if (kafkaTaskInfo.getPartitions().size() == 2) {
                Assertions.assertTrue(kafkaTaskInfo.getPartitions().contains(100));
                Assertions.assertTrue(kafkaTaskInfo.getPartitions().contains(300));
            } else {
                Assertions.assertTrue(kafkaTaskInfo.getPartitions().contains(200));
            }
        }
    }

    @Test
    public void testEmptyTaskQueue(@Injectable RoutineLoadMgr routineLoadManager) throws InterruptedException {
        new Expectations() {
            {
                routineLoadManager.getClusterIdleSlotNum();
                result = 1;
                times = 1;
            }
        };

        // Return the empty-queue timeout result without waiting. Assert outside the scheduler's catch blocks.
        class EmptyTaskQueue extends LinkedBlockingQueue<RoutineLoadTaskInfo> {
            private int polls;
            private long timeout;
            private TimeUnit unit;

            @Override
            public RoutineLoadTaskInfo poll(long timeout, TimeUnit unit) {
                polls++;
                this.timeout = timeout;
                this.unit = unit;
                return null;
            }
        }

        EmptyTaskQueue queue = new EmptyTaskQueue();
        List<String> dispatchCalls = new CopyOnWriteArrayList<>();
        List<String> scheduledCalls = new CopyOnWriteArrayList<>();
        ExecutorService dispatch = Reflection.newProxy(ExecutorService.class, (proxy, method, args) -> {
            dispatchCalls.add(method.getName());
            return Defaults.defaultValue(method.getReturnType());
        });
        ScheduledExecutorService scheduled = Reflection.newProxy(ScheduledExecutorService.class, (proxy, method, args) -> {
            scheduledCalls.add(method.getName());
            return Defaults.defaultValue(method.getReturnType());
        });

        // Both process and runAfterLeaseValid can log a failure and return. Observe the existing
        // synchronous configuration directly so other loggers keep their runtime levels.
        Logger logger = (Logger) LogManager.getLogger(RoutineLoadTaskScheduler.class);
        LoggerConfig config = logger.get();
        Assertions.assertEquals(Logger.class, logger.getClass(), "Capture requires a synchronous logger");
        Assertions.assertFalse(config instanceof AsyncLoggerConfig);
        Assertions.assertNull(logger.getContext().getConfiguration().getFilter());
        Assertions.assertNull(config.getFilter());
        Assertions.assertTrue(logger.isWarnEnabled());

        Thread caller = Thread.currentThread();
        List<Level> warnings = new ArrayList<>();
        AbstractAppender capture = new AbstractAppender("emptyQueue-" + UUID.randomUUID(), null, null,
                true, Property.EMPTY_ARRAY) {
            @Override
            public void append(LogEvent event) {
                if (Thread.currentThread() == caller && logger.getName().equals(event.getLoggerName())
                        && event.getLevel().isMoreSpecificThan(Level.WARN)) {
                    warnings.add(event.getLevel());
                }
            }
        };

        RoutineLoadTaskScheduler routineLoadTaskScheduler = new RoutineLoadTaskScheduler(routineLoadManager);
        ExecutorService threadPool = Deencapsulation.getField(routineLoadTaskScheduler, "threadPool");
        try {
            ScheduledExecutorService scheduledPool =
                    Deencapsulation.getField(routineLoadTaskScheduler, "scheduledExecutorService");
            try {
                Deencapsulation.setField(routineLoadTaskScheduler, "needScheduleTasksQueue", queue);
                Deencapsulation.setField(routineLoadTaskScheduler, "threadPool", dispatch);
                Deencapsulation.setField(routineLoadTaskScheduler, "scheduledExecutorService", scheduled);
                try {
                    capture.start();
                    config.addAppender(capture, Level.WARN, null);
                    Assertions.assertTrue(capture.isStarted());
                    Assertions.assertSame(capture, logger.get().getAppenders().get(capture.getName()));

                    routineLoadTaskScheduler.runAfterLeaseValid();

                    Assertions.assertSame(capture, logger.get().getAppenders().get(capture.getName()));
                    Assertions.assertTrue(capture.isStarted());
                    Assertions.assertTrue(logger.isWarnEnabled());
                } finally {
                    try {
                        if (config.getAppenders().get(capture.getName()) == capture) {
                            config.removeAppender(capture.getName());
                        }
                    } finally {
                        capture.stop();
                    }
                }
            } finally {
                scheduledPool.shutdown();
                Assertions.assertTrue(scheduledPool.awaitTermination(1, TimeUnit.SECONDS));
            }
        } finally {
            threadPool.shutdown();
            Assertions.assertTrue(threadPool.awaitTermination(1, TimeUnit.SECONDS));
        }

        Assertions.assertFalse(config.getAppenders().containsKey(capture.getName()));
        Assertions.assertTrue(capture.isStopped());
        Assertions.assertEquals(1, queue.polls);
        Assertions.assertEquals(10L, queue.timeout);
        Assertions.assertSame(TimeUnit.SECONDS, queue.unit);
        Assertions.assertEquals(List.of(), dispatchCalls, "Unexpected threadPool calls");
        Assertions.assertEquals(List.of(), scheduledCalls, "Unexpected scheduledExecutorService calls");
        Assertions.assertEquals(List.of(), warnings, "Unexpected scheduler warnings or errors");
    }

    public void functionTest(@Mocked GlobalStateMgr globalStateMgr,
                             @Mocked SystemInfoService systemInfoService,
                             @Injectable Database database) throws DdlException, InterruptedException {
        new Expectations() {
            {
                minTimes = 0;
                result = tResourceInfo;
            }
        };

        KafkaRoutineLoadJob kafkaRoutineLoadJob = new KafkaRoutineLoadJob(1L, "test", 1L, 1L,
                "10.74.167.16:8092", "test");
        RoutineLoadMgr routineLoadManager = new RoutineLoadMgr();
        routineLoadManager.addRoutineLoadJob(kafkaRoutineLoadJob, "db");

        List<Long> backendIds = new ArrayList<>();
        backendIds.add(1L);

        new Expectations() {
            {
                globalStateMgr.getRoutineLoadMgr();
                minTimes = 0;
                result = routineLoadManager;
                globalStateMgr.getLocalMetastore().getDb(anyLong);
                minTimes = 0;
                result = database;
                systemInfoService.getBackendIds(true);
                minTimes = 0;
                result = backendIds;
            }
        };

        RoutineLoadScheduler routineLoadScheduler = new RoutineLoadScheduler();

        RoutineLoadTaskScheduler routineLoadTaskScheduler = new RoutineLoadTaskScheduler();
        routineLoadTaskScheduler.setInterval(5000);

        // LeaderDaemon manages its own worker thread; .start() spawns a daemon thread that
        // runs the loop. The previous ExecutorService.submit() pattern relied on the old
        // FrontendDaemon implementing Runnable, which LeaderDaemon does not.
        routineLoadScheduler.start();
        routineLoadTaskScheduler.start();

        KafkaRoutineLoadJob kafkaRoutineLoadJob1 = new KafkaRoutineLoadJob(1L, "test_custom_partition",
                 1L, 1L, "xxx", "test_1");
        List<Integer> customKafkaPartitions = new ArrayList<>();
        customKafkaPartitions.add(2);
        Deencapsulation.setField(kafkaRoutineLoadJob1, "customKafkaPartitions", customKafkaPartitions);
        routineLoadManager.addRoutineLoadJob(kafkaRoutineLoadJob1, "db");

        Thread.sleep(10000);
    }

    @Test
    public void testOnStoppedRestoresRunningJobsToDurableNeedSchedule() throws Exception {
        KafkaRoutineLoadJob job = new KafkaRoutineLoadJob(1L, "test_demotion_reset", 1L, 1L,
                "10.74.167.16:8092", "test");
        RoutineLoadMgr routineLoadManager = new RoutineLoadMgr();
        // The replay-path insert skips the journal write (no EditLog in this bare-manager test).
        routineLoadManager.replayCreateRoutineLoadJob(job);

        // Leader-session shape: the NEED_SCHEDULE -> RUNNING transition is deliberately unjournaled
        // (the durable copy stays NEED_SCHEDULE) and the job carries task bookkeeping. The task has
        // no BE assigned, like a task waiting in the scheduler queue at demotion time.
        job.state = RoutineLoadJob.JobState.RUNNING;
        job.routineLoadTaskInfoList.add(new KafkaTaskInfo(UUID.randomUUID(), job, 10L,
                System.currentTimeMillis(), Maps.newHashMap(), 60_000L));

        new RoutineLoadScheduler(routineLoadManager).onStopped();

        Assertions.assertEquals(RoutineLoadJob.JobState.NEED_SCHEDULE, job.getState(),
                "demotion must restore the unjournaled RUNNING state to its durable NEED_SCHEDULE shape");
        Assertions.assertTrue(job.routineLoadTaskInfoList.isEmpty(),
                "leader-session task bookkeeping must be dropped so the next leader re-divides cleanly");
    }
}
