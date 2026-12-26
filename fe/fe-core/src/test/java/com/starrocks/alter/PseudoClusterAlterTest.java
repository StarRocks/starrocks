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

package com.starrocks.alter;

import com.google.common.util.concurrent.Uninterruptibles;
import com.starrocks.alter.AlterJobV2.JobState;
import com.starrocks.common.Config;
import com.starrocks.pseudocluster.PseudoCluster;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.task.AgentBatchTask;
import com.starrocks.task.AgentTask;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.Statement;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class PseudoClusterAlterTest {
    private static PseudoCluster cluster;
    private static Runnable restoreConfig;
    private static boolean databaseCreated;

    @BeforeAll
    public static void setUp() throws Exception {
        setUpCluster(false);
    }

    protected static void setUpCluster(boolean newPublish) throws Exception {
        // shutdown(true) deletes the run directory, but does not reset the singleton.
        Assertions.assertNull(PseudoCluster.getInstance(), "Each publish mode needs a fresh fork");
        var previousInterval = Config.alter_scheduler_interval_millisecond;
        boolean previousPublish = Config.enable_new_publish_mechanism;
        restoreConfig = () -> {
            Config.alter_scheduler_interval_millisecond = previousInterval;
            Config.enable_new_publish_mechanism = previousPublish;
        };
        Config.alter_scheduler_interval_millisecond = 1000;
        Config.enable_new_publish_mechanism = newPublish;
        cluster = PseudoCluster.getOrCreateWithRandomPort(true, 3);
        cluster.runSql(null, "create database test");
        databaseCreated = true;
        Assertions.assertEquals(newPublish, Config.enable_new_publish_mechanism);
        System.out.printf("ALTER fixture pid=%d newPublish=%s%n", ProcessHandle.current().pid(), newPublish);
    }

    @AfterAll
    public static void tearDown() throws Exception {
        try {
            if (databaseCreated) {
                cluster.runSql(null, "drop database test force");
            }
        } finally {
            try {
                if (cluster != null) {
                    cluster.shutdown(true);
                }
            } finally {
                if (restoreConfig != null) {
                    restoreConfig.run();
                }
            }
        }
    }

    @Test
    public void testAlterTableSimple() throws Exception {
        runAlter("table_simple", false);
    }

    @Test
    public void testAlterTableWithTaskFailure() throws Exception {
        String injectedError = "injected alter task error";
        cluster.getBackend(10001).injectAlterTaskError(injectedError);
        AgentBatchTask batch = runAlter("table_simple_with_1_failure", false);
        Assertions.assertTrue(batch.isFinished());
        AgentTask retried = batch.getAllTasks().stream()
                .filter(task -> task.getFailedTimes() > 0 && String.valueOf(task.getErrorMsg()).contains(injectedError))
                .findFirst().orElseThrow(() -> new AssertionError("Expected a retried ALTER task after injection on BE 10001"));
        System.out.printf("Finished ALTER task signature=%d failures=%d error=%s%n",
                retried.getSignature(), retried.getFailedTimes(), retried.getErrorMsg());
    }

    @Test
    public void testAlterTableWithConcurrentInsert() throws Exception {
        runAlter("table_concurrent_insert", true);
    }

    private AgentBatchTask runAlter(String table, boolean concurrentInsert) throws Exception {
        AlterHandler handler = GlobalStateMgr.getCurrentState().getAlterJobMgr().getSchemaChangeHandler();
        long expectedFinished = handler.getAlterJobV2Num(JobState.FINISHED) + 1;
        String createTableSql = PseudoCluster.newCreateTableSqlBuilder().setTableName(table).build();
        String insertSql = PseudoCluster.buildInsertSql("test", table);
        cluster.runSqls("test", createTableSql, insertSql, insertSql, insertSql);
        long tableId = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable("test", table).getId();
        // Unlike a light column change, adding the bitmap index creates a schema change job.
        cluster.runSql("test", "alter table " + table + " add index age_bitmap(age) using bitmap");
        SchemaChangeJobV2 job = (SchemaChangeJobV2) handler.getAlterJobsV2().values().stream()
                .filter(candidate -> candidate.getTableId() == tableId).findFirst()
                .orElseThrow(() -> new AssertionError("Missing ALTER job for " + table + " id=" + tableId));
        AgentBatchTask batch = awaitAlter(job, concurrentInsert ? insertSql : null);
        Assertions.assertEquals(expectedFinished, handler.getAlterJobV2Num(JobState.FINISHED).longValue(), table);
        return batch;
    }

    private volatile JobState lastState;
    private volatile boolean stopRequested;

    private AgentBatchTask awaitAlter(SchemaChangeJobV2 job, String insertSql) throws Exception {
        // Bound the monitor acquisition too: run() can wait for replica creation while holding the job lock.
        FutureTask<AgentBatchTask> progress = new FutureTask<>(() -> {
            AgentBatchTask batch;
            synchronized (job) {
                // Completion replaces this batch in pruneMeta(). Keep the original for retry verification.
                batch = job.schemaChangeBatchTask;
            }
            if (insertSql == null) {
                while (!finished(job)) {
                    Thread.sleep(50);
                }
            } else {
                insertUntilFinished(job, insertSql);
            }
            return batch;
        });
        Thread worker = new Thread(progress, "alter-test-" + job.getJobId());
        // Preserve the original failure if cleanup also fails. JDBC may consume an interrupt.
        try (AutoCloseable cleanup = () -> {
            stopRequested = true;
            progress.cancel(true);
            Uninterruptibles.joinUninterruptibly(worker, 20, TimeUnit.SECONDS);
            Assertions.assertFalse(worker.isAlive(), "Worker did not stop: " + worker.getName());
        }) {
            worker.start();
            try {
                return progress.get(90, TimeUnit.SECONDS);
            } catch (TimeoutException e) {
                throw new AssertionError("Timed out waiting for ALTER " + job.getJobId() + " on " + job.getTableName()
                        + ", last state=" + lastState, e);
            }
        }
    }

    private boolean finished(AlterJobV2 job) throws InterruptedException {
        // jobState is not volatile. Sample under the same monitor as run()/cancel(), never across SQL.
        synchronized (job) {
            if (stopRequested || Thread.interrupted()) {
                throw new InterruptedException();
            }
            lastState = job.getJobState();
            if (lastState == JobState.CANCELLED) {
                Assertions.fail("ALTER " + job.getJobId() + " on " + job.getTableName() + " cancelled: " + job.errMsg);
            }
            return lastState == JobState.FINISHED;
        }
    }

    private void insertUntilFinished(AlterJobV2 job, String sql) throws Exception {
        // Use a single real session: runSql would borrow per insert and retry RPC failures indefinitely.
        try (Connection connection = cluster.getQueryConnection(); Statement stmt = connection.createStatement()) {
            stmt.setQueryTimeout(15);
            stmt.execute("use test");
            int during = 0;
            int after = 0;
            int total = 0;
            // Budget two former 5s/10s scheduler rounds at one insert per 2s, plus the trailing insert.
            int minWrites = Config.enable_new_publish_mechanism ? 11 : 6;
            long nextWrite = System.nanoTime();
            while (after < 2 || total < minWrites) {
                TimeUnit.NANOSECONDS.sleep(nextWrite - System.nanoTime());
                boolean alreadyFinished = finished(job);
                // Space starts, not completions. Back off on a slow ALTER rather than flooding the cluster.
                int intervalMs = total >= minWrites && !alreadyFinished ? 500 : 100;
                nextWrite = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(intervalMs);
                stmt.execute(sql);
                total++;
                if (alreadyFinished) {
                    after++;
                } else if (!finished(job)) {
                    // Do not credit a write straddling FINISHED to either phase.
                    during++;
                }
            }
            System.out.printf("ALTER job=%d newPublish=%s worker inserts: during=%d after=%d total=%d%n",
                    job.getJobId(), Config.enable_new_publish_mechanism, during, after, total);
            Assertions.assertTrue(during > 0, "No successful insert while ALTER was active");
            Assertions.assertTrue(after >= 2, "Expected two successful inserts after FINISHED");
        }
    }
}
