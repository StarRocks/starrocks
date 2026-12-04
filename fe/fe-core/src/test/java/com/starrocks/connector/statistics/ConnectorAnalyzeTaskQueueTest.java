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

package com.starrocks.connector.statistics;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.common.ThreadPoolManager;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.plan.ConnectorPlanTestBase;
import com.starrocks.statistic.AnalyzeStatus;
import com.starrocks.statistic.ColumnStatsMeta;
import com.starrocks.statistic.ExternalAnalyzeStatus;
import com.starrocks.statistic.ExternalBasicStatsMeta;
import com.starrocks.statistic.StatisticUtils;
import com.starrocks.statistic.StatsConstants;
import com.starrocks.utframe.UtFrameUtils;
import io.trino.hive.$internal.org.apache.commons.lang3.tuple.Triple;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntSupplier;

public class ConnectorAnalyzeTaskQueueTest {
    private static ConnectContext ctx;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        ctx = UtFrameUtils.createDefaultCtx();
        ConnectorPlanTestBase.mockHiveCatalog(ctx);
    }

    @Test
    public void testAddPendingTaskWithMerge() {
        Table table = GlobalStateMgr.getCurrentState().getMetadataMgr().getTable(ctx, "hive0",
                "partitioned_db", "orders");
        String tableUUID = table.getUUID();
        Triple<String, Database, Table> tableTriple = StatisticsUtils.getTableTripleByUUID(ctx, tableUUID);
        ConnectorAnalyzeTask task1 = new ConnectorAnalyzeTask(tableTriple, Sets.newHashSet("o_orderkey", "o_custkey"));

        ConnectorAnalyzeTaskQueue queue = new ConnectorAnalyzeTaskQueue();
        queue.addPendingTask(tableUUID, task1);
        Assertions.assertEquals(1, queue.getPendingTaskSize());
        // merge task
        ConnectorAnalyzeTask task2 = new ConnectorAnalyzeTask(tableTriple, Sets.newHashSet("o_orderstatus"));
        queue.addPendingTask(tableUUID, task2);
        Assertions.assertEquals(1, queue.getPendingTaskSize());
    }

    @Test
    public void testAddPendingTaskExceedLimit() {
        Table table = GlobalStateMgr.getCurrentState().getMetadataMgr().getTable(ctx, "hive0",
                "partitioned_db", "orders");
        String tableUUID = table.getUUID();
        Triple<String, Database, Table> tableTriple = StatisticsUtils.getTableTripleByUUID(ctx, tableUUID);
        ConnectorAnalyzeTask task1 = new ConnectorAnalyzeTask(tableTriple, Sets.newHashSet("o_orderkey", "o_custkey"));

        long oldLimit = Config.connector_table_query_trigger_analyze_max_pending_task_num;
        Config.connector_table_query_trigger_analyze_max_pending_task_num = 1;
        try {
            ConnectorAnalyzeTaskQueue queue = new ConnectorAnalyzeTaskQueue();
            queue.addPendingTask(tableUUID, task1);
            Assertions.assertEquals(1, queue.getPendingTaskSize());
            // a full queue still merges new columns into a table that is already pending
            ConnectorAnalyzeTask task2 = new ConnectorAnalyzeTask(tableTriple, Sets.newHashSet("o_orderstatus"));
            Assertions.assertTrue(queue.addPendingTask(tableUUID, task2));
            Assertions.assertEquals(1, queue.getPendingTaskSize());
            Assertions.assertTrue(task1.getColumns().contains("o_orderstatus"));
            // but rejects a new table
            ConnectorAnalyzeTask task3 = new ConnectorAnalyzeTask(tableTriple, Sets.newHashSet("o_orderkey"));
            Assertions.assertFalse(queue.addPendingTask(tableUUID + "_other", task3));
            Assertions.assertEquals(1, queue.getPendingTaskSize());
        } finally {
            Config.connector_table_query_trigger_analyze_max_pending_task_num = oldLimit;
        }
    }

    @Test
    public void testScheduledPendingTask() {
        Table table = GlobalStateMgr.getCurrentState().getMetadataMgr().getTable(ctx, "hive0",
                "partitioned_db", "orders");
        String tableUUID = table.getUUID();
        Triple<String, Database, Table> tableTriple = StatisticsUtils.getTableTripleByUUID(ctx, tableUUID);
        ConnectorAnalyzeTask task1 = new ConnectorAnalyzeTask(tableTriple, Sets.newHashSet("o_orderkey", "o_custkey"));

        ConnectorAnalyzeTaskQueue queue = new ConnectorAnalyzeTaskQueue();
        queue.addPendingTask(tableUUID, task1);
        Assertions.assertEquals(1, queue.getPendingTaskSize());

        queue.schedulePendingTask();
        Assertions.assertEquals(0, queue.getPendingTaskSize());

        ConnectorAnalyzeTask task2 = new ConnectorAnalyzeTask(tableTriple, Sets.newHashSet("o_custkey", "o_orderstatus"));
        queue.addPendingTask(tableUUID, task2);

        Config.connector_table_query_trigger_analyze_max_running_task_num = 0;
        queue.schedulePendingTask();
        Assertions.assertEquals(1, queue.getPendingTaskSize());
        Config.connector_table_query_trigger_analyze_max_running_task_num = 2;
        // task2 is kept pending until task1 of the same table finishes
        waitUntil(queue::getRunningTaskSize, 0);
        queue.schedulePendingTask();
        Assertions.assertEquals(0, queue.getPendingTaskSize());
    }

<<<<<<< HEAD
=======
    private static AnalyzeStatus statusWith(StatsConstants.ScheduleStatus scheduleStatus, String tableUUID) {
        AnalyzeStatus status = new ExternalAnalyzeStatus(1L, "hive0", "partitioned_db", "orders", tableUUID,
                Lists.newArrayList("o_orderkey"), StatsConstants.AnalyzeType.FULL,
                StatsConstants.ScheduleType.ONCE, Maps.newHashMap(), LocalDateTime.now());
        status.setStatus(scheduleStatus);
        return status;
    }

    @Test
    public void testFailedAnalyzeIsNotRetriedOnEveryTick() {
        Table table = GlobalStateMgr.getCurrentState().getMetadataMgr().getTable(ctx, "hive0",
                "partitioned_db", "orders");
        String tableUUID = table.getUUID();
        Triple<String, Database, Table> tableTriple = StatisticsUtils.getTableTripleByUUID(ctx, tableUUID);

        ConnectorAnalyzeTaskQueue queue = new ConnectorAnalyzeTaskQueue();
        queue.recordOutcome(tableUUID, Optional.of(statusWith(StatsConstants.ScheduleStatus.FAILED, tableUUID)), null);

        // The statistics this job failed to collect are still missing, so the next query asks for them
        // again right away. Without a cooldown that request would be accepted every schedule tick.
        Assertions.assertFalse(queue.addPendingTask(tableUUID,
                new ConnectorAnalyzeTask(tableTriple, Sets.newHashSet("o_orderkey"))));
        Assertions.assertEquals(0, queue.getPendingTaskSize());
    }

    @Test
    public void testCooldownLengthensWhileFailuresContinue() {
        Table table = GlobalStateMgr.getCurrentState().getMetadataMgr().getTable(ctx, "hive0",
                "partitioned_db", "orders");
        String tableUUID = table.getUUID();

        ConnectorAnalyzeTaskQueue queue = new ConnectorAnalyzeTaskQueue();
        queue.recordOutcome(tableUUID, Optional.of(statusWith(StatsConstants.ScheduleStatus.FAILED, tableUUID)), null);
        long afterFirst = queue.cooldownRemainingMs(tableUUID);
        queue.recordOutcome(tableUUID, Optional.of(statusWith(StatsConstants.ScheduleStatus.FAILED, tableUUID)), null);
        long afterSecond = queue.cooldownRemainingMs(tableUUID);

        Assertions.assertTrue(afterFirst > 0);
        Assertions.assertTrue(afterSecond > afterFirst,
                "expected the wait to grow, got " + afterFirst + " then " + afterSecond);
        Assertions.assertTrue(afterSecond <=
                Config.connector_table_query_trigger_analyze_failure_backoff_max_second * 1000L);
    }

    @Test
    public void testSuccessClearsTheCooldown() {
        Table table = GlobalStateMgr.getCurrentState().getMetadataMgr().getTable(ctx, "hive0",
                "partitioned_db", "orders");
        String tableUUID = table.getUUID();
        Triple<String, Database, Table> tableTriple = StatisticsUtils.getTableTripleByUUID(ctx, tableUUID);

        ConnectorAnalyzeTaskQueue queue = new ConnectorAnalyzeTaskQueue();
        queue.recordOutcome(tableUUID, Optional.of(statusWith(StatsConstants.ScheduleStatus.FAILED, tableUUID)), null);
        queue.recordOutcome(tableUUID, Optional.of(statusWith(StatsConstants.ScheduleStatus.FINISH, tableUUID)), null);

        Assertions.assertTrue(queue.cooldownRemainingMs(tableUUID) <= 0);
        Assertions.assertTrue(queue.addPendingTask(tableUUID,
                new ConnectorAnalyzeTask(tableTriple, Sets.newHashSet("o_orderkey"))));
    }

    @Test
    public void testAnAttemptThatFoundNothingToDoIsNeitherFailureNorSuccess() {
        Table table = GlobalStateMgr.getCurrentState().getMetadataMgr().getTable(ctx, "hive0",
                "partitioned_db", "orders");
        String tableUUID = table.getUUID();

        ConnectorAnalyzeTaskQueue queue = new ConnectorAnalyzeTaskQueue();
        queue.recordOutcome(tableUUID, Optional.of(statusWith(StatsConstants.ScheduleStatus.FAILED, tableUUID)), null);
        long beforeEmpty = queue.cooldownRemainingMs(tableUUID);
        // An analyze that was skipped because one was already running says nothing either way, so it must
        // not clear the cooldown a real failure just set.
        queue.recordOutcome(tableUUID, Optional.empty(), null);

        Assertions.assertTrue(queue.cooldownRemainingMs(tableUUID) > 0);
        Assertions.assertTrue(queue.cooldownRemainingMs(tableUUID) <= beforeEmpty);
    }

    @Test
    public void testCooldownCanBeTurnedOff() {
        Table table = GlobalStateMgr.getCurrentState().getMetadataMgr().getTable(ctx, "hive0",
                "partitioned_db", "orders");
        String tableUUID = table.getUUID();
        Triple<String, Database, Table> tableTriple = StatisticsUtils.getTableTripleByUUID(ctx, tableUUID);

        ConnectorAnalyzeTaskQueue queue = new ConnectorAnalyzeTaskQueue();
        queue.recordOutcome(tableUUID, Optional.of(statusWith(StatsConstants.ScheduleStatus.FAILED, tableUUID)), null);
        long saved = Config.connector_table_query_trigger_analyze_failure_backoff_max_second;
        try {
            Config.connector_table_query_trigger_analyze_failure_backoff_max_second = 0;
            Assertions.assertTrue(queue.addPendingTask(tableUUID,
                    new ConnectorAnalyzeTask(tableTriple, Sets.newHashSet("o_orderkey"))));
        } finally {
            Config.connector_table_query_trigger_analyze_failure_backoff_max_second = saved;
        }
    }

    private static class InstantTask extends ConnectorAnalyzeTask {
        private final AtomicInteger runCount;

        InstantTask(Triple<String, Database, Table> tableTriple, Set<String> columns, AtomicInteger runCount) {
            super(tableTriple, columns);
            this.runCount = runCount;
        }

        @Override
        public Optional<AnalyzeStatus> run() {
            runCount.incrementAndGet();
            return Optional.empty();
        }
    }

>>>>>>> 0c808aa3123... [BugFix][RB-2184] Start the next triggered analyze when one finishes (#72440)
    private static class BlockingTask extends ConnectorAnalyzeTask {
        private final CountDownLatch latch = new CountDownLatch(1);
        private final AtomicInteger runCount;

        BlockingTask(Triple<String, Database, Table> tableTriple, Set<String> columns, AtomicInteger runCount) {
            super(tableTriple, columns);
            this.runCount = runCount;
        }

        @Override
        public Optional<AnalyzeStatus> run() {
            runCount.incrementAndGet();
            try {
                latch.await(60, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return Optional.empty();
        }

        void finish() {
            latch.countDown();
        }
    }

    private static void waitUntil(IntSupplier actual, int expected) {
        for (int i = 0; i < 1000 && actual.getAsInt() != expected; i++) {
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        Assertions.assertEquals(expected, actual.getAsInt());
    }

    private static Triple<String, Database, Table> getOrdersTableTriple() {
        Table table = GlobalStateMgr.getCurrentState().getMetadataMgr().getTable(ctx, "hive0",
                "partitioned_db", "orders");
        return StatisticsUtils.getTableTripleByUUID(ctx, table.getUUID());
    }

    @Test
    public void testScheduleSameTableWhileRunning() {
        Triple<String, Database, Table> tableTriple = getOrdersTableTriple();
        String tableUUID = tableTriple.getRight().getUUID();
        int oldLimit = Config.connector_table_query_trigger_analyze_max_running_task_num;
        Config.connector_table_query_trigger_analyze_max_running_task_num = 2;
        ExecutorService pool = ThreadPoolManager.newDaemonFixedThreadPoolWithAbortPolicy(2, 2,
                "connector-trigger-analyze-test-pool", false);
        try {
            ConnectorAnalyzeTaskQueue queue = new ConnectorAnalyzeTaskQueue(pool);
            AtomicInteger runCount = new AtomicInteger();
            BlockingTask task1 = new BlockingTask(tableTriple, Sets.newHashSet("o_orderkey"), runCount);
            queue.addPendingTask(tableUUID, task1);
            queue.schedulePendingTask();
            waitUntil(runCount::get, 1);
            Assertions.assertEquals(1, queue.getRunningTaskSize());

            // a task for the same table with remaining columns is accepted while task1 is running,
            // but it must not be dispatched (and must not overwrite the running entry) until task1 finishes
            BlockingTask task2 = new BlockingTask(tableTriple, Sets.newHashSet("o_orderkey", "o_custkey"), runCount);
            Assertions.assertTrue(queue.addPendingTask(tableUUID, task2));
            queue.schedulePendingTask();
            Assertions.assertEquals(1, queue.getPendingTaskSize());
            Assertions.assertEquals(1, queue.getRunningTaskSize());
            Assertions.assertEquals(1, runCount.get());

            task1.finish();
            // the finishing task starts the pending one itself; no new schedule tick is needed
            waitUntil(runCount::get, 2);
            Assertions.assertEquals(0, queue.getPendingTaskSize());
            Assertions.assertEquals(1, queue.getRunningTaskSize());

            task2.finish();
            waitUntil(queue::getRunningTaskSize, 0);
        } finally {
            Config.connector_table_query_trigger_analyze_max_running_task_num = oldLimit;
            pool.shutdownNow();
        }
    }

    @Test
    public void testNextPendingTaskStartsWhenOneFinishes() {
        Triple<String, Database, Table> tableTriple = getOrdersTableTriple();
        int oldLimit = Config.connector_table_query_trigger_analyze_max_running_task_num;
        Config.connector_table_query_trigger_analyze_max_running_task_num = 2;
        ExecutorService pool = ThreadPoolManager.newDaemonFixedThreadPoolWithAbortPolicy(2, 2,
                "connector-trigger-analyze-test-pool", false);
        try {
            ConnectorAnalyzeTaskQueue queue = new ConnectorAnalyzeTaskQueue(pool);
            AtomicInteger runCount = new AtomicInteger();
            int tables = 6;
            for (int i = 0; i < tables; i++) {
                queue.addPendingTask("uuid-" + i, new InstantTask(tableTriple, Sets.newHashSet("o_orderkey"), runCount));
            }
            // one schedule tick only: every task must still run, each one dispatching the next as it finishes
            queue.schedulePendingTask();
            waitUntil(runCount::get, tables);
            waitUntil(queue::getPendingTaskSize, 0);
            Assertions.assertEquals(tables, runCount.get());
        } finally {
            Config.connector_table_query_trigger_analyze_max_running_task_num = oldLimit;
            pool.shutdownNow();
        }
    }

    @Test
    public void testNoDispatchFromCompletionAfterLosingLeadership() {
        Triple<String, Database, Table> tableTriple = getOrdersTableTriple();
        String tableUUID = tableTriple.getRight().getUUID();
        int oldLimit = Config.connector_table_query_trigger_analyze_max_running_task_num;
        Config.connector_table_query_trigger_analyze_max_running_task_num = 2;
        AtomicBoolean leader = new AtomicBoolean(true);
        new MockUp<GlobalStateMgr>() {
            @Mock
            public boolean isLeader() {
                return leader.get();
            }
        };
        ExecutorService pool = ThreadPoolManager.newDaemonFixedThreadPoolWithAbortPolicy(2, 2,
                "connector-trigger-analyze-test-pool", false);
        try {
            ConnectorAnalyzeTaskQueue queue = new ConnectorAnalyzeTaskQueue(pool);
            AtomicInteger runCount = new AtomicInteger();
            BlockingTask task1 = new BlockingTask(tableTriple, Sets.newHashSet("o_orderkey"), runCount);
            queue.addPendingTask(tableUUID, task1);
            queue.schedulePendingTask();
            waitUntil(runCount::get, 1);

            // queued while this FE was still the leader
            queue.addPendingTask("uuid-after-demotion", new InstantTask(tableTriple,
                    Sets.newHashSet("o_orderkey"), runCount));
            Assertions.assertEquals(1, queue.getPendingTaskSize());

            // the running collection finishes after demotion: it must not start the pending task, which a
            // follower would consume with a journal write that the closed WAL rejects
            leader.set(false);
            task1.finish();
            waitUntil(queue::getRunningTaskSize, 0);
            try {
                Thread.sleep(300);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            Assertions.assertEquals(1, runCount.get());
            Assertions.assertEquals(1, queue.getPendingTaskSize());

            // the next periodic tick on the leader dispatches it
            leader.set(true);
            queue.schedulePendingTask();
            waitUntil(runCount::get, 2);
            waitUntil(queue::getPendingTaskSize, 0);
        } finally {
            Config.connector_table_query_trigger_analyze_max_running_task_num = oldLimit;
            pool.shutdownNow();
        }
    }

    @Test
    public void testScheduleRejectedBySubmitPool() {
        Triple<String, Database, Table> tableTriple = getOrdersTableTriple();
        String tableUUID = tableTriple.getRight().getUUID();
        int oldLimit = Config.connector_table_query_trigger_analyze_max_running_task_num;
        Config.connector_table_query_trigger_analyze_max_running_task_num = 2;
        try {
            ConnectorAnalyzeTaskQueue queue = new ConnectorAnalyzeTaskQueue(command -> {
                throw new RejectedExecutionException("mock rejected");
            });
            AtomicInteger runCount = new AtomicInteger();
            queue.addPendingTask(tableUUID, new BlockingTask(tableTriple, Sets.newHashSet("o_orderkey"), runCount));

            // rejected task must not leak in running tasks and must be kept pending for the next round
            Assertions.assertDoesNotThrow(queue::schedulePendingTask);
            Assertions.assertEquals(0, queue.getRunningTaskSize());
            Assertions.assertEquals(1, queue.getPendingTaskSize());
            Assertions.assertFalse(queue.isMaxRunningConcurrencyReached());

            // retried in the next round, still not leaked
            Assertions.assertDoesNotThrow(queue::schedulePendingTask);
            Assertions.assertEquals(0, queue.getRunningTaskSize());
            Assertions.assertEquals(1, queue.getPendingTaskSize());
            Assertions.assertEquals(0, runCount.get());
        } finally {
            Config.connector_table_query_trigger_analyze_max_running_task_num = oldLimit;
        }
    }

    private static AnalyzeStatus statusWith(StatsConstants.ScheduleStatus scheduleStatus, String tableUUID) {
        AnalyzeStatus status = new ExternalAnalyzeStatus(1L, "hive0", "partitioned_db", "orders", tableUUID,
                Lists.newArrayList("o_orderkey"), StatsConstants.AnalyzeType.FULL,
                StatsConstants.ScheduleType.ONCE, Maps.newHashMap(), LocalDateTime.now());
        status.setStatus(scheduleStatus);
        return status;
    }

    @Test
    public void testFailedAnalyzeIsNotRetriedOnEveryTick() {
        Table table = GlobalStateMgr.getCurrentState().getMetadataMgr().getTable(ctx, "hive0",
                "partitioned_db", "orders");
        String tableUUID = table.getUUID();
        Triple<String, Database, Table> tableTriple = StatisticsUtils.getTableTripleByUUID(ctx, tableUUID);

        ConnectorAnalyzeTaskQueue queue = new ConnectorAnalyzeTaskQueue();
        queue.recordOutcome(tableUUID, Optional.of(statusWith(StatsConstants.ScheduleStatus.FAILED, tableUUID)), null);

        // The statistics this job failed to collect are still missing, so the next query asks for them
        // again right away. Without a cooldown that request would be accepted every schedule tick.
        Assertions.assertFalse(queue.addPendingTask(tableUUID,
                new ConnectorAnalyzeTask(tableTriple, Sets.newHashSet("o_orderkey"))));
        Assertions.assertEquals(0, queue.getPendingTaskSize());
    }

    @Test
    public void testCooldownLengthensWhileFailuresContinue() {
        Table table = GlobalStateMgr.getCurrentState().getMetadataMgr().getTable(ctx, "hive0",
                "partitioned_db", "orders");
        String tableUUID = table.getUUID();

        ConnectorAnalyzeTaskQueue queue = new ConnectorAnalyzeTaskQueue();
        queue.recordOutcome(tableUUID, Optional.of(statusWith(StatsConstants.ScheduleStatus.FAILED, tableUUID)), null);
        long afterFirst = queue.cooldownRemainingMs(tableUUID);
        queue.recordOutcome(tableUUID, Optional.of(statusWith(StatsConstants.ScheduleStatus.FAILED, tableUUID)), null);
        long afterSecond = queue.cooldownRemainingMs(tableUUID);

        Assertions.assertTrue(afterFirst > 0);
        Assertions.assertTrue(afterSecond > afterFirst,
                "expected the wait to grow, got " + afterFirst + " then " + afterSecond);
        Assertions.assertTrue(afterSecond <=
                Config.connector_table_query_trigger_analyze_failure_backoff_max_second * 1000L);
    }

    @Test
    public void testSuccessClearsTheCooldown() {
        Table table = GlobalStateMgr.getCurrentState().getMetadataMgr().getTable(ctx, "hive0",
                "partitioned_db", "orders");
        String tableUUID = table.getUUID();
        Triple<String, Database, Table> tableTriple = StatisticsUtils.getTableTripleByUUID(ctx, tableUUID);

        ConnectorAnalyzeTaskQueue queue = new ConnectorAnalyzeTaskQueue();
        queue.recordOutcome(tableUUID, Optional.of(statusWith(StatsConstants.ScheduleStatus.FAILED, tableUUID)), null);
        queue.recordOutcome(tableUUID, Optional.of(statusWith(StatsConstants.ScheduleStatus.FINISH, tableUUID)), null);

        Assertions.assertTrue(queue.cooldownRemainingMs(tableUUID) <= 0);
        Assertions.assertTrue(queue.addPendingTask(tableUUID,
                new ConnectorAnalyzeTask(tableTriple, Sets.newHashSet("o_orderkey"))));
    }

    @Test
    public void testAnAttemptThatFoundNothingToDoIsNeitherFailureNorSuccess() {
        Table table = GlobalStateMgr.getCurrentState().getMetadataMgr().getTable(ctx, "hive0",
                "partitioned_db", "orders");
        String tableUUID = table.getUUID();

        ConnectorAnalyzeTaskQueue queue = new ConnectorAnalyzeTaskQueue();
        queue.recordOutcome(tableUUID, Optional.of(statusWith(StatsConstants.ScheduleStatus.FAILED, tableUUID)), null);
        long beforeEmpty = queue.cooldownRemainingMs(tableUUID);
        // An analyze that was skipped because one was already running says nothing either way, so it must
        // not clear the cooldown a real failure just set.
        queue.recordOutcome(tableUUID, Optional.empty(), null);

        Assertions.assertTrue(queue.cooldownRemainingMs(tableUUID) > 0);
        Assertions.assertTrue(queue.cooldownRemainingMs(tableUUID) <= beforeEmpty);
    }

    @Test
    public void testCooldownCanBeTurnedOff() {
        Table table = GlobalStateMgr.getCurrentState().getMetadataMgr().getTable(ctx, "hive0",
                "partitioned_db", "orders");
        String tableUUID = table.getUUID();
        Triple<String, Database, Table> tableTriple = StatisticsUtils.getTableTripleByUUID(ctx, tableUUID);

        ConnectorAnalyzeTaskQueue queue = new ConnectorAnalyzeTaskQueue();
        queue.recordOutcome(tableUUID, Optional.of(statusWith(StatsConstants.ScheduleStatus.FAILED, tableUUID)), null);
        long saved = Config.connector_table_query_trigger_analyze_failure_backoff_max_second;
        try {
            Config.connector_table_query_trigger_analyze_failure_backoff_max_second = 0;
            Assertions.assertTrue(queue.addPendingTask(tableUUID,
                    new ConnectorAnalyzeTask(tableTriple, Sets.newHashSet("o_orderkey"))));
        } finally {
            Config.connector_table_query_trigger_analyze_failure_backoff_max_second = saved;
        }
    }

    @Test
    public void testPoolFollowsMaxRunningTaskNum() {
        Triple<String, Database, Table> tableTriple = getOrdersTableTriple();
        int oldLimit = Config.connector_table_query_trigger_analyze_max_running_task_num;
        Config.connector_table_query_trigger_analyze_max_running_task_num = 2;
        ThreadPoolExecutor pool = ThreadPoolManager.newDaemonFixedThreadPoolWithAbortPolicy(2, 2,
                "connector-trigger-analyze-test-pool", false);
        List<BlockingTask> tasks = Lists.newArrayList();
        try {
            ConnectorAnalyzeTaskQueue queue = new ConnectorAnalyzeTaskQueue(pool);
            AtomicInteger runCount = new AtomicInteger();
            for (int i = 0; i < 4; i++) {
                BlockingTask task = new BlockingTask(tableTriple, Sets.newHashSet("o_orderkey"), runCount);
                tasks.add(task);
                Assertions.assertTrue(queue.addPendingTask("t" + i, task));
            }
            queue.schedulePendingTask();
            waitUntil(runCount::get, 2);
            Assertions.assertEquals(2, queue.getPendingTaskSize());

            // raising the limit grows the pool, so the extra tasks run instead of being rejected
            Config.connector_table_query_trigger_analyze_max_running_task_num = 4;
            queue.schedulePendingTask();
            Assertions.assertEquals(4, pool.getCorePoolSize());
            Assertions.assertEquals(4, pool.getMaximumPoolSize());
            Assertions.assertEquals(0, queue.getPendingTaskSize());
            waitUntil(runCount::get, 4);
            Assertions.assertEquals(4, queue.getRunningTaskSize());

            // lowering it shrinks the pool
            Config.connector_table_query_trigger_analyze_max_running_task_num = 1;
            queue.schedulePendingTask();
            Assertions.assertEquals(1, pool.getCorePoolSize());
            Assertions.assertEquals(1, pool.getMaximumPoolSize());

            // a non-positive limit keeps one thread
            Config.connector_table_query_trigger_analyze_max_running_task_num = 0;
            queue.schedulePendingTask();
            Assertions.assertEquals(1, pool.getMaximumPoolSize());
        } finally {
            tasks.forEach(BlockingTask::finish);
            Config.connector_table_query_trigger_analyze_max_running_task_num = oldLimit;
            pool.shutdownNow();
        }
    }

    // Statistics meta for orders.o_custkey, collected at the given time.
    private static ExternalBasicStatsMeta putCustkeyStats(String tableUUID, ColumnStatsMeta columnStatsMeta) {
        ExternalBasicStatsMeta meta = new ExternalBasicStatsMeta("hive0", "partitioned_db", "orders",
                Lists.newArrayList("o_custkey"), StatsConstants.AnalyzeType.FULL, columnStatsMeta.getUpdateTime(),
                Maps.newHashMap());
        meta.setTableUUID(tableUUID);
        meta.addColumnStatsMeta(columnStatsMeta);
        GlobalStateMgr.getCurrentState().getAnalyzeMgr().replayAddExternalBasicStatsMeta(meta);
        return meta;
    }

    private static ConnectorAnalyzeTask checkedTask(Triple<String, Database, Table> tableTriple, long checkedAtMs,
                                                    LocalDateTime tableUpdateTime) {
        ConnectorAnalyzeTask task = new ConnectorAnalyzeTask(tableTriple, Sets.newHashSet("o_custkey"));
        task.setCheckResult(checkedAtMs, tableUpdateTime);
        return task;
    }

    // After a check finds the table unchanged, triggers of columns collected after the table's last change are
    // held off for the shorter analyze interval: the table is not re-checked (and its metastore not re-read)
    // on every schedule tick.
    @Test
    public void testUpToDateColumnsHeldOff() {
        Triple<String, Database, Table> tableTriple = getOrdersTableTriple();
        String tableUUID = tableTriple.getRight().getUUID();
        LocalDateTime tableUpdate = LocalDateTime.now().minusDays(10).withNano(0);
        ExternalBasicStatsMeta meta = putCustkeyStats(tableUUID,
                new ColumnStatsMeta("o_custkey", StatsConstants.AnalyzeType.FULL, tableUpdate.plusDays(7)));
        try {
            ConnectorAnalyzeTaskQueue queue = new ConnectorAnalyzeTaskQueue();
            queue.recordCheck(tableUUID, checkedTask(tableTriple, System.currentTimeMillis(), tableUpdate));

            // held off: nothing left to queue
            Assertions.assertFalse(queue.addPendingTask(tableUUID,
                    new ConnectorAnalyzeTask(tableTriple, Sets.newHashSet("o_custkey"))));
            Assertions.assertEquals(0, queue.getPendingTaskSize());

            // re-collected since the check: still after the table's last change, still held
            meta.addColumnStatsMeta(new ColumnStatsMeta("o_custkey", StatsConstants.AnalyzeType.FULL,
                    LocalDateTime.now().withNano(0)));
            Assertions.assertFalse(queue.addPendingTask(tableUUID,
                    new ConnectorAnalyzeTask(tableTriple, Sets.newHashSet("o_custkey"))));

            // a column without statistics still goes through
            ConnectorAnalyzeTask mixed = new ConnectorAnalyzeTask(tableTriple, Sets.newHashSet("o_custkey", "o_orderkey"));
            Assertions.assertTrue(queue.addPendingTask(tableUUID, mixed));
            Assertions.assertEquals(Set.of("o_orderkey"), mixed.getColumns());
        } finally {
            GlobalStateMgr.getCurrentState().getAnalyzeMgr().removeExternalBasicStatsMeta("hive0",
                    "partitioned_db", "orders");
        }
    }

    // The hold only covers columns the check shows to need no collection, and only for the interval.
    @Test
    public void testUpToDateHoldReleased() {
        Triple<String, Database, Table> tableTriple = getOrdersTableTriple();
        String tableUUID = tableTriple.getRight().getUUID();
        LocalDateTime tableUpdate = LocalDateTime.now().minusDays(10).withNano(0);
        long oldSmall = Config.connector_table_query_trigger_analyze_small_table_interval;
        try {
            // collected before the table's last change: due, as the check itself would decide
            putCustkeyStats(tableUUID,
                    new ColumnStatsMeta("o_custkey", StatsConstants.AnalyzeType.FULL, tableUpdate.minusHours(1)));
            ConnectorAnalyzeTaskQueue stale = new ConnectorAnalyzeTaskQueue();
            stale.recordCheck(tableUUID, checkedTask(tableTriple, System.currentTimeMillis(), tableUpdate));
            Assertions.assertTrue(stale.addPendingTask(tableUUID,
                    new ConnectorAnalyzeTask(tableTriple, Sets.newHashSet("o_custkey"))));

            // a previous collection left partitions uncollected: always resumed
            putCustkeyStats(tableUUID, new ColumnStatsMeta("o_custkey", StatsConstants.AnalyzeType.SAMPLE,
                    tableUpdate.plusDays(7), Sets.newHashSet(1L), 10, 5));
            ConnectorAnalyzeTaskQueue incomplete = new ConnectorAnalyzeTaskQueue();
            incomplete.recordCheck(tableUUID, checkedTask(tableTriple, System.currentTimeMillis(), tableUpdate));
            Assertions.assertTrue(incomplete.addPendingTask(tableUUID,
                    new ConnectorAnalyzeTask(tableTriple, Sets.newHashSet("o_custkey"))));

            // up to date, but the check is older than the interval: checked again
            putCustkeyStats(tableUUID,
                    new ColumnStatsMeta("o_custkey", StatsConstants.AnalyzeType.FULL, tableUpdate.plusDays(7)));
            ConnectorAnalyzeTaskQueue checkedLongAgo = new ConnectorAnalyzeTaskQueue();
            checkedLongAgo.recordCheck(tableUUID, checkedTask(tableTriple,
                    System.currentTimeMillis() - oldSmall * 1000L - 1000L, tableUpdate));
            Assertions.assertTrue(checkedLongAgo.addPendingTask(tableUUID,
                    new ConnectorAnalyzeTask(tableTriple, Sets.newHashSet("o_custkey"))));

            // no update time from the connector: nothing recorded
            ConnectorAnalyzeTaskQueue noUpdateTime = new ConnectorAnalyzeTaskQueue();
            noUpdateTime.recordCheck(tableUUID, checkedTask(tableTriple, System.currentTimeMillis(), null));
            Assertions.assertTrue(noUpdateTime.addPendingTask(tableUUID,
                    new ConnectorAnalyzeTask(tableTriple, Sets.newHashSet("o_custkey"))));

            // statistics dropped since the check: not held
            ConnectorAnalyzeTaskQueue dropped = new ConnectorAnalyzeTaskQueue();
            dropped.recordCheck(tableUUID, checkedTask(tableTriple, System.currentTimeMillis(), tableUpdate));
            GlobalStateMgr.getCurrentState().getAnalyzeMgr().removeExternalBasicStatsMeta("hive0",
                    "partitioned_db", "orders");
            Assertions.assertTrue(dropped.addPendingTask(tableUUID,
                    new ConnectorAnalyzeTask(tableTriple, Sets.newHashSet("o_custkey"))));

            // hold disabled: every trigger goes through, as before
            putCustkeyStats(tableUUID,
                    new ColumnStatsMeta("o_custkey", StatsConstants.AnalyzeType.FULL, tableUpdate.plusDays(7)));
            Config.connector_table_query_trigger_analyze_small_table_interval = 0;
            ConnectorAnalyzeTaskQueue disabled = new ConnectorAnalyzeTaskQueue();
            disabled.recordCheck(tableUUID, checkedTask(tableTriple, System.currentTimeMillis(), tableUpdate));
            Assertions.assertTrue(disabled.addPendingTask(tableUUID,
                    new ConnectorAnalyzeTask(tableTriple, Sets.newHashSet("o_custkey"))));
        } finally {
            Config.connector_table_query_trigger_analyze_small_table_interval = oldSmall;
            GlobalStateMgr.getCurrentState().getAnalyzeMgr().removeExternalBasicStatsMeta("hive0",
                    "partitioned_db", "orders");
        }
    }

    // A trigger that was queued before the table's running check recorded its result is filtered again when it
    // is dispatched, instead of reading the table a second time within the interval.
    @Test
    public void testPendingTaskRefilteredAtDispatch() {
        Triple<String, Database, Table> tableTriple = getOrdersTableTriple();
        String tableUUID = tableTriple.getRight().getUUID();
        LocalDateTime tableUpdate = LocalDateTime.now().minusDays(10).withNano(0);
        putCustkeyStats(tableUUID,
                new ColumnStatsMeta("o_custkey", StatsConstants.AnalyzeType.FULL, tableUpdate.plusDays(7)));
        try {
            AtomicInteger submitted = new AtomicInteger();
            ConnectorAnalyzeTaskQueue queue = new ConnectorAnalyzeTaskQueue(command -> submitted.incrementAndGet());
            // queued before any check of the table finished
            Assertions.assertTrue(queue.addPendingTask(tableUUID,
                    new ConnectorAnalyzeTask(tableTriple, Sets.newHashSet("o_custkey"))));
            // then the check that was running records its result
            queue.recordCheck(tableUUID, checkedTask(tableTriple, System.currentTimeMillis(), tableUpdate));

            queue.schedulePendingTask();
            Assertions.assertEquals(0, submitted.get());
            Assertions.assertEquals(0, queue.getPendingTaskSize());
            Assertions.assertEquals(0, queue.getRunningTaskSize());
        } finally {
            GlobalStateMgr.getCurrentState().getAnalyzeMgr().removeExternalBasicStatsMeta("hive0",
                    "partitioned_db", "orders");
        }
    }

    // End to end through the scheduler: a run that finds the table unchanged reads the table's last update time
    // (every partition, on a partitioned Hive table) once, and the next triggers do not read it again until the
    // hold expires.
    @Test
    public void testUnchangedTableNotRecheckedUntilHoldExpires() throws Exception {
        Triple<String, Database, Table> tableTriple = getOrdersTableTriple();
        String tableUUID = tableTriple.getRight().getUUID();
        // an analyze left running on this table by another test would make the run skip before checking
        GlobalStateMgr.getCurrentState().getAnalyzeMgr().getAnalyzeStatusMap().clear();
        AtomicInteger lastUpdateReads = new AtomicInteger();
        new MockUp<StatisticUtils>() {
            @Mock
            public LocalDateTime getTableLastUpdateTime(Table table) {
                lastUpdateReads.incrementAndGet();
                return LocalDateTime.now().minusDays(10);
            }
        };
        putCustkeyStats(tableUUID, new ColumnStatsMeta("o_custkey", StatsConstants.AnalyzeType.FULL,
                LocalDateTime.now().minusDays(3).withNano(0)));
        long oldSmall = Config.connector_table_query_trigger_analyze_small_table_interval;
        try {
            ConnectorAnalyzeTaskQueue queue = new ConnectorAnalyzeTaskQueue(Runnable::run);

            // first trigger: checked once, found up to date, nothing collected
            Assertions.assertTrue(queue.addPendingTask(tableUUID,
                    new ConnectorAnalyzeTask(tableTriple, Sets.newHashSet("o_custkey"))));
            queue.schedulePendingTask();
            Assertions.assertEquals(1, lastUpdateReads.get());
            Assertions.assertEquals(0, queue.getRunningTaskSize());

            // queries keep raising it: held off, the table is not read again
            for (int i = 0; i < 5; i++) {
                Assertions.assertFalse(queue.addPendingTask(tableUUID,
                        new ConnectorAnalyzeTask(tableTriple, Sets.newHashSet("o_custkey"))));
                queue.schedulePendingTask();
            }
            Assertions.assertEquals(1, lastUpdateReads.get());

            // once the hold expires the column is checked again
            Config.connector_table_query_trigger_analyze_small_table_interval = 1;
            Thread.sleep(1100);
            Assertions.assertTrue(queue.addPendingTask(tableUUID,
                    new ConnectorAnalyzeTask(tableTriple, Sets.newHashSet("o_custkey"))));
            queue.schedulePendingTask();
            Assertions.assertEquals(2, lastUpdateReads.get());
        } finally {
            Config.connector_table_query_trigger_analyze_small_table_interval = oldSmall;
            GlobalStateMgr.getCurrentState().getAnalyzeMgr().removeExternalBasicStatsMeta("hive0",
                    "partitioned_db", "orders");
        }
    }
}
