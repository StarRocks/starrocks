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

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.starrocks.catalog.Database;
import com.starrocks.common.Config;
import com.starrocks.common.FeConstants;
import com.starrocks.common.InternalErrorCode;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.KafkaUtil;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.CreateRoutineLoadStmt;
import com.starrocks.system.BackendHbResponse;
import com.starrocks.system.ComputeNode;
import com.starrocks.thrift.TKafkaRLTaskProgress;
import com.starrocks.thrift.TLoadSourceType;
import com.starrocks.thrift.TRLTaskTxnCommitAttachment;
import com.starrocks.thrift.TRoutineLoadTask;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.transaction.DatabaseTransactionMgr;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.TransactionException;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.TransactionStatus;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import com.starrocks.warehouse.WarehouseIdleChecker;
import com.starrocks.warehouse.cngroup.ComputeResource;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.filter.AbstractFilter;
import org.apache.logging.log4j.util.StackLocatorUtil;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;

/**
 * Explores the lifecycle of the rounds of a coordinated job as a state machine. The test plays the scheduler and the
 * executors of the rounds and makes the calls they make, in the orders the threads of an FE can take: the callbacks of
 * several rounds in any order, a round failing at every point of its life (its instances, its wait for the round before
 * it, its commit, its transaction timing out under it), classic fallback, and pause, resume, rescheduling and leader
 * demotion while rounds are in flight. The job itself, its transactions and their callbacks are the real ones.
 *
 * <p>After every step the job must keep one chain of rounds that starts at its committed progress, commit contiguous
 * offset ranges in order, never move its progress back, count every committed row once, and leak no slot, waiting round,
 * round bookkeeping or job lock. A violation names the seed or the steps that reproduce it. The walks keep going after a
 * violation of the bookkeeping, and every kind of violation found is reported together. Two tests also run the executors
 * of rounds and other callers on threads of their own, for orders of the threads that one thread cannot play.
 */
public class CoordinatedRoundModelTest {
    private static final String DB = "rl_round_model_db";
    private static final List<Integer> PARTITIONS = List.of(0, 1, 2);
    // the cached latest offset of every partition, far beyond what the rounds consume: a round always finds data
    private static final long SOURCE_END = 1L << 40;
    private static final long COMMIT_WAIT_MS = 60000;
    private static final int RANDOM_WALKS = 250;
    private static final int WALK_STEPS = 80;
    // the most paths one cascade scenario explores; reaching it fails the test rather than cutting the search short
    private static final int MAX_PATHS_PER_SCENARIO = 3000;
    // Violations of the bookkeeping leave the rounds themselves correct, so a walk goes on to look for others.
    private static final Set<String> SOFT_VIOLATIONS = Set.of("written rounds", "committed rounds", "waiting round");

    private static ConnectContext connectContext;
    private static Database db;
    private static boolean savedEmptyLoadAsError;
    private static long savedSlowLockThresholdMs;
    // the times the job forgot its rounds, see CoordinatedRoundState.reset
    private static int resets = 0;

    // the tasks the jobs hand to the task scheduler, in order
    private final List<RoutineLoadTaskInfo> queued = Collections.synchronizedList(new ArrayList<>());
    private RoutineLoadMgr routineLoadMgr;
    private RoutineLoadTaskScheduler scheduler;
    private int classicTasksSent = 0;
    private int jobNum = 0;
    // Only active while exploring callback orders or random walks on one thread.
    private CommitWarnings commitWarnings;

    @BeforeAll
    public static void beforeClass() throws Exception {
        FeConstants.runningUnitTest = true;
        UtFrameUtils.createMinStarRocksCluster();
        // The rounds of the model commit without tablet commit infos, which a load with rows always has: without
        // this, every round that loaded rows would be refused as an empty load.
        savedEmptyLoadAsError = Config.empty_load_as_error;
        Config.empty_load_as_error = false;
        // A thread whose wait for a job lock outlasts this queues for the lock again, behind the threads that came
        // after it: the orders of the threads that the tests set up would not hold.
        savedSlowLockThresholdMs = Config.slow_lock_threshold_ms;
        Config.slow_lock_threshold_ms = 600000L;
        // a committed round becomes visible only when the model publishes it
        GlobalStateMgr.getCurrentState().getPublishVersionDaemon().setStop();
        connectContext = UtFrameUtils.createDefaultCtx();
        new StarRocksAssert(connectContext).withDatabase(DB).useDatabase(DB)
                .withTable("CREATE TABLE t1 (k1 INT, v1 INT) DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1 "
                        + "PROPERTIES('replication_num' = '1')");
        db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB);
    }

    @AfterAll
    public static void afterClass() {
        Config.empty_load_as_error = savedEmptyLoadAsError;
        Config.slow_lock_threshold_ms = savedSlowLockThresholdMs;
    }

    @BeforeEach
    public void setUp() {
        connectContext.setThreadLocalInfo();
        for (ComputeNode node : GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackends()) {
            node.setKafkaScanRangeSupported(true);
        }
        new MockUp<BackendHbResponse>() {
            @Mock
            public boolean isKafkaScanRangeSupported() {
                return true;
            }
        };
        RoutineLoadMgr mgr = new RoutineLoadMgr();
        mgr.updateBeTaskSlot();
        routineLoadMgr = mgr;
        // The jobs of the model live in a manager of their own, out of reach of the FE's schedulers; their callbacks
        // give the slots of their tasks back to it.
        new MockUp<GlobalStateMgr>() {
            @Mock
            public RoutineLoadMgr getRoutineLoadMgr() {
                return mgr;
            }
        };
        new MockUp<RoutineLoadTaskScheduler>() {
            @Mock
            public void addTaskInQueue(RoutineLoadTaskInfo task) {
                queued.add(task);
            }

            @Mock
            public void addTasksInQueue(List<RoutineLoadTaskInfo> tasks) {
                queued.addAll(tasks);
            }
        };
        scheduler = new RoutineLoadTaskScheduler(mgr);
        new MockUp<KafkaUtil>() {
            @Mock
            public void commitOffsets(String brokerList, String topic, ImmutableMap<String, String> properties,
                                      Map<Integer, Long> offsets, long nodeId, ComputeResource computeResource) {
            }

            @Mock
            public Map<Integer, Long> getLatestOffsets(String brokerList, String topic,
                                                       ImmutableMap<String, String> properties,
                                                       List<Integer> partitions, ComputeResource computeResource) {
                Map<Integer, Long> latest = new HashMap<>();
                for (int partition : partitions) {
                    latest.put(partition, SOURCE_END);
                }
                return latest;
            }
        };
        // the classic tasks the scheduler sends to a BE, which the model then commits or aborts as a BE would
        new MockUp<KafkaTaskInfo>() {
            @Mock
            public TRoutineLoadTask createRoutineLoadTask() {
                classicTasksSent++;
                TRoutineLoadTask classicTask = new TRoutineLoadTask();
                classicTask.setType(TLoadSourceType.KAFKA);
                classicTask.setJob_id(1L);
                classicTask.setId(new TUniqueId(1L, 1L));
                classicTask.setTxn_id(1L);
                classicTask.setAuth_code(0L);
                return classicTask;
            }
        };
        // The model runs the coordinated rounds itself. A round the scheduler picks up fails to plan, so the
        // scheduler runs it in the classic way, as when a node cannot consume Kafka scan ranges.
        new MockUp<CoordinatedRoundExecutor>() {
            @Mock
            boolean plan() {
                return false;
            }
        };
        new MockUp<CoordinatedRoundState>() {
            @Mock
            void reset(Invocation invocation) {
                resets++;
                invocation.proceed();
                CommitWarnings warnings = commitWarnings;
                if (warnings != null && Thread.currentThread() == warnings.owner) {
                    warnings.lastReset = invocation.getInvokedInstance();
                }
            }
        };
    }

    // The same missing-task rejection recurs across paths. Keep the first stack in each exploration.
    private final class CommitWarnings extends AbstractFilter implements AutoCloseable {
        private static final String TXN_LOGGER = GlobalTransactionMgr.class.getName();
        private final Thread owner = Thread.currentThread();
        private final String exploration;
        private LoggerConfig config;
        private CoordinatedRoundState lastReset;
        private String expected;
        private int matches;

        CommitWarnings(String exploration) {
            this.exploration = exploration;
        }

        void install() {
            if (LogManager.getContext(false) instanceof LoggerContext context) {
                config = context.getConfiguration().getLoggerConfig(TXN_LOGGER);
                start();
                config.addFilter(this);
                commitWarnings = this;
            }
        }

        @Override
        public Result filter(LogEvent event) {
            // The synchronous root logger is shared with the rest of the FE.
            if (Thread.currentThread() != owner || expected == null || event.getThreadId() != owner.getId()
                    || event.getLevel() != Level.WARN || !TXN_LOGGER.equals(event.getLoggerName()) || event.getMessage() == null
                    || !"fail to commit".equals(event.getMessage().getFormattedMessage())) {
                return Result.NEUTRAL;
            }
            Throwable thrown = event.getThrown();
            if (thrown == null || thrown.getClass() != TransactionException.class || !expected.equals(thrown.getMessage())
                    || thrown.getCause() != null || thrown.getSuppressed().length != 0) {
                return Result.NEUTRAL;
            }
            StackTraceElement[] trace = thrown.getStackTrace();
            if (trace.length == 0 || !RoutineLoadJob.class.getName().equals(trace[0].getClassName())
                    || !"executeBeforeCheck".equals(trace[0].getMethodName())) {
                return Result.NEUTRAL;
            }
            // LoggerConfig can filter before it enables location capture for the appenders.
            StackTraceElement source = event.getSource();
            if (source == null && event.getLoggerFqcn() != null) {
                source = StackLocatorUtil.calcLocation(event.getLoggerFqcn());
            }
            if (source == null || !TXN_LOGGER.equals(source.getClassName())
                    || !"retryCommitOnRateLimitExceededInterruptibly".equals(source.getMethodName())) {
                return Result.NEUTRAL;
            }
            return ++matches == 1 ? Result.NEUTRAL : Result.DENY;
        }

        @Override
        public void close() {
            commitWarnings = null;
            if (config != null) {
                try {
                    config.removeFilter(this);
                } finally {
                    stop();
                }
            }
            if (matches > 0) {
                System.out.println(exploration + ": kept first commit rejection after task reset; suppressed "
                        + (matches - 1) + " repeats");
            }
        }
    }

    // ---------------------------------------------------------------- the tests

    /**
     * Every order of the callbacks of the rounds that a failure dooms, from chains of one to four written rounds, with
     * the failure at the head, in the middle and at the tail, through every kind of abort, and through pause, demotion
     * and classic fallback; each path may also let a round that took over go on for one step between the callbacks.
     */
    @Test
    public void testEveryCallbackOrderAfterAFailureInAChain() throws Exception {
        try (CommitWarnings warnings = new CommitWarnings("callback orders")) {
            warnings.install();
            exploreCallbackOrders();
        }
    }

    private void exploreCallbackOrders() throws Exception {
        connectContext.setThreadLocalInfo();
        long startMs = System.currentTimeMillis();
        Violations violations = new Violations();
        int explored = 0;
        for (int written = 1; written <= 4; written++) {
            int n = written;
            Map<String, Prefix> scenarios = new LinkedHashMap<>();
            scenarios.put("head commit rejected", m -> m.apply(m.step(Kind.COMMIT, "R1", Outcome.REJECTED)));
            scenarios.put("head commit rate limited", m -> m.apply(m.step(Kind.COMMIT, "R1", Outcome.RATE_LIMITED)));
            scenarios.put("head txn timed out by the txn manager", m -> m.apply(m.step(Kind.TXN_TIMEOUT, "R1",
                    Outcome.NONE)));
            scenarios.put("tail txn timed out by the txn manager", m -> m.apply(m.step(Kind.TXN_TIMEOUT, "R" + n,
                    Outcome.NONE)));
            scenarios.put("consuming tail failed", m -> {
                m.apply(m.step(Kind.SCHEDULE, "R" + (n + 1), Outcome.NONE));
                m.apply(m.step(Kind.START, "R" + (n + 1), Outcome.NONE));
                m.apply(m.step(Kind.FINISH, "R" + (n + 1), Outcome.FAILED));
            });
            scenarios.put("consuming tail timed out", m -> {
                m.apply(m.step(Kind.SCHEDULE, "R" + (n + 1), Outcome.NONE));
                m.apply(m.step(Kind.START, "R" + (n + 1), Outcome.NONE));
                m.apply(m.step(Kind.FINISH, "R" + (n + 1), Outcome.TIMED_OUT));
            });
            scenarios.put("paused with rounds in flight", m -> m.apply(m.jobStep(Kind.PAUSE)));
            // the round that consumes finishes after its job forgot it
            scenarios.put("paused and resumed while the tail consumes", m -> {
                m.apply(m.step(Kind.SCHEDULE, "R" + (n + 1), Outcome.NONE));
                m.apply(m.step(Kind.START, "R" + (n + 1), Outcome.NONE));
                m.apply(m.jobStep(Kind.PAUSE));
                m.apply(m.jobStep(Kind.RESUME));
            });
            // the head of the chain consumes when the job forgets it, and finishes after the job started over
            scenarios.put("paused and resumed while the head consumes", m -> {
                for (int i = 1; i <= n; i++) {
                    m.apply(m.step(Kind.COMMIT, "R" + i, Outcome.OK));
                }
                m.apply(m.step(Kind.SCHEDULE, "R" + (n + 1), Outcome.NONE));
                m.apply(m.step(Kind.START, "R" + (n + 1), Outcome.NONE));
                m.apply(m.jobStep(Kind.PAUSE));
                m.apply(m.jobStep(Kind.RESUME));
            });
            scenarios.put("txn of the consuming tail timed out", m -> {
                m.apply(m.step(Kind.SCHEDULE, "R" + (n + 1), Outcome.NONE));
                m.apply(m.step(Kind.START, "R" + (n + 1), Outcome.NONE));
                m.apply(m.step(Kind.TXN_TIMEOUT, "R" + (n + 1), Outcome.NONE));
            });
            scenarios.put("leader demoted with rounds in flight", m -> m.apply(m.jobStep(Kind.DEMOTE)));
            scenarios.put("classic fallback waiting, then head commit rejected", m -> {
                m.apply(m.step(Kind.SCHEDULE_CLASSIC, "R" + (n + 1), Outcome.NONE));
                m.apply(m.step(Kind.COMMIT, "R1", Outcome.REJECTED));
            });
            if (written >= 2) {
                scenarios.put("middle round gave up waiting", m -> m.apply(m.step(Kind.WAIT_TIMEOUT, "R2",
                        Outcome.NONE)));
                scenarios.put("head committed, next head rejected", m -> {
                    m.apply(m.step(Kind.COMMIT, "R1", Outcome.OK));
                    m.apply(m.step(Kind.COMMIT, "R2", Outcome.REJECTED));
                });
            }
            for (Map.Entry<String, Prefix> scenario : scenarios.entrySet()) {
                String name = written + " written round(s), " + scenario.getKey();
                explored += exploreOrders(name, written, scenario.getValue(), violations);
            }
        }
        System.out.println("explored " + explored + " paths in " + (System.currentTimeMillis() - startMs) + " ms");
        violations.assertNone();
    }

    /**
     * Random walks over every step, from fixed seeds: rounds are scheduled, consume, fail in every way, wait, commit
     * or are rejected, become visible, run in the classic way, time out, while the job is paused, resumed,
     * rescheduled and demoted. A slow spell now and then holds the commits back, so that rounds pile up.
     */
    @Test
    public void testRandomWalksKeepOneChainAndLoadEveryRowOnce() throws Exception {
        try (CommitWarnings warnings = new CommitWarnings("random walks")) {
            warnings.install();
            exploreRandomWalks();
        }
    }

    private void exploreRandomWalks() throws Exception {
        connectContext.setThreadLocalInfo();
        long startMs = System.currentTimeMillis();
        Violations violations = new Violations();
        for (long seed = 0; seed < RANDOM_WALKS; seed++) {
            Model m = new Model("seed " + seed, seed, violations);
            try {
                for (int i = 0; i < WALK_STEPS && !m.broken; i++) {
                    m.randomStep();
                }
                if (!m.broken) {
                    m.settle();
                }
                if (!m.broken) {
                    m.stop();
                }
            } catch (Throwable e) {
                violations.add("exception", m, describeException(e));
            } finally {
                m.cleanup();
            }
        }
        System.out.println(RANDOM_WALKS + " walks in " + (System.currentTimeMillis() - startMs) + " ms");
        violations.assertNone();
    }

    /**
     * Stopping, cancelling, pausing or demoting a job wakes its rounds that wait for the round before them to commit,
     * and their executors abort their txns at once, on threads of their own, while the change of state still holds the
     * job lock: they find the callback of the job and wait for the lock in beforeAborted. They must leave the job lock
     * free, also when the job stopped meanwhile and removed the callback that afterAborted would come through: the
     * scheduler of the routine loads takes the lock of every job, so a lock left held stops every routine load of the
     * FE. The test holds a stop or a cancel until the woken executor waits for the lock, as a quick thread does, and
     * lets a STOP that waited during a pause take the lock before the round the pause woke.
     */
    @Test
    public void testRoundsWokenByAChangeOfStateLeaveTheJobLockFree() throws Exception {
        connectContext.setThreadLocalInfo();
        // A job that stops or is cancelled drops its tasks, notes when it finished, then removes its callback. Each case
        // sets what that note waits for, to let an executor woken by then reach the job lock first, and clears it when
        // it ends: the mock-up then only calls the real method.
        AtomicReference<Consumer<String>> onJobFinishNoted = new AtomicReference<>();
        new MockUp<WarehouseIdleChecker>() {
            @Mock
            public void updateJobLastFinishTime(Invocation invocation, long warehouseId, String info) {
                Consumer<String> hold = onJobFinishNoted.get();
                if (hold != null) {
                    hold.accept(info);
                }
                invocation.proceed();
            }
        };
        for (String change : List.of("stopped", "cancelled", "paused", "demoted", "paused, then stopped")) {
            Model m = new Model("a round waits while the job is " + change, 0, new Violations());
            try {
                // R1 written and free to commit, R2 written and waiting for R1 to commit
                m.writtenChain(2);
                Round waiting = m.round("R2");
                CompletableFuture<Boolean> previous = waiting.task.getPreviousRoundCommitted();
                Assertions.assertNotNull(previous, () -> m.describe("R2 does not wait for R1"));
                AtomicReference<Throwable> failure = new AtomicReference<>();
                List<Thread> threads = new ArrayList<>();
                // CoordinatedRoundExecutor.commitAfterPreviousRound, then CoordinatedRoundExecutor.finish, which aborts
                threads.add(startThread("executor of R2", failure, () -> {
                    if (!previous.get(60, TimeUnit.SECONDS)) {
                        abortAsTheExecutor(m, waiting, CoordinatedRoundExecutor.PREVIOUS_ROUND_ABORTED);
                    }
                }));
                String finishInfo = "RoutineLoad: name: " + m.job.getName();
                onJobFinishNoted.set(info -> {
                    if (finishInfo.equals(info) && previous.isDone()) {
                        awaitQueued(m.job.lock, 1);
                    }
                });
                switch (change) {
                    case "stopped":
                        stopJob(m);
                        break;
                    case "cancelled":
                        m.job.updateState(RoutineLoadJob.JobState.CANCELLED,
                                new ErrorReason(InternalErrorCode.TABLE_ERR, "table not exist"));
                        break;
                    case "paused":
                        pauseJob(m);
                        break;
                    case "demoted":
                        m.job.resetToLastDurableStateOnDemotion();
                        break;
                    default:
                        // a STOP that came while the job lock was held waits for it ahead of the round the pause wakes
                        m.job.writeLock();
                        try {
                            threads.add(startThread("STOP", failure, () -> stopJob(m)));
                            awaitQueued(m.job.lock, 1);
                            pauseJob(m);
                            awaitQueued(m.job.lock, 2);
                        } finally {
                            m.job.writeUnlock();
                        }
                        break;
                }
                assertJobLockFree(m, threads, failure, "the job was " + change);
                Assertions.assertEquals(TransactionStatus.ABORTED, m.txnStatus(waiting),
                        () -> m.describe("the txn of R2 is not aborted"));
            } finally {
                onJobFinishNoted.set(null);
                cleanupWithoutTheJobLock(m);
            }
        }
    }

    /**
     * The abort of a round may also wait for the job lock while something else ends what the abort is about: the job
     * stops and removes the callback that afterAborted would come through, or another abort of the same txn, as when a
     * round and the txn manager both give up on a txn that ran out of time, aborts it first, so that this one aborts
     * nothing and calls no afterAborted. Neither may leave the job lock held, also not once the job was switched to the
     * classic mode: a pause drops the round without waiting for its executor, and an ALTER of the paused job may switch
     * it while the executor finishes the round.
     */
    @Test
    public void testAnAbortThatMeetsAStopOrAnotherAbortLeavesTheJobLockFree() throws Exception {
        connectContext.setThreadLocalInfo();
        String switched = "the job was switched to the classic mode and the txn manager aborts the txn too";
        for (String race : List.of("the job stops", "the txn manager aborts the txn too", switched)) {
            Model m = new Model("the executor of R1 aborts it while " + race, 0, new Violations());
            try {
                m.writtenChain(1);
                Round head = m.round("R1");
                if (race.equals(switched)) {
                    pauseJob(m);
                    // what ALTER ROUTINE LOAD ... PROPERTIES ("execution_mode" = "classic") sets
                    Map<String, String> properties = Deencapsulation.getField(m.job, "jobProperties");
                    properties.put(RoutineLoadExecutionMode.PROPERTY, RoutineLoadExecutionMode.CLASSIC.toPropertyValue());
                    Assertions.assertEquals(RoutineLoadExecutionMode.CLASSIC, m.job.getExecutionMode());
                }
                AtomicReference<Throwable> failure = new AtomicReference<>();
                List<Thread> threads = new ArrayList<>();
                m.job.writeLock();
                try {
                    // its commit was rejected: it aborts, and waits for the job lock in beforeAborted
                    threads.add(startThread("executor of R1", failure,
                            () -> abortAsTheExecutor(m, head, "failed to commit: injected rejection")));
                    awaitQueued(m.job.lock, 1);
                    if (race.equals("the job stops")) {
                        stopJob(m);
                    } else {
                        // the abort of the txn manager waits for the txn lock, which the executor's abort holds
                        TransactionState state = txnMgr().getTransactionState(m.job.getDbId(), head.task.getTxnId());
                        ReentrantReadWriteLock txnLock = Deencapsulation.getField(state, "txnLock");
                        threads.add(startThread("txn manager", failure, () -> txnMgr().abortTransaction(
                                m.job.getDbId(), head.task.getTxnId(), DatabaseTransactionMgr.TXN_TIMEOUT_BY_MANAGER)));
                        awaitQueued(txnLock, 1);
                    }
                } finally {
                    m.job.writeUnlock();
                }
                assertJobLockFree(m, threads, failure, race);
                Assertions.assertEquals(TransactionStatus.ABORTED, m.txnStatus(head),
                        () -> m.describe("the txn of R1 is not aborted"));
            } finally {
                cleanupWithoutTheJobLock(m);
            }
        }
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    // a thread of its own, with the connect context, that keeps what it throws
    private static Thread startThread(String name, AtomicReference<Throwable> failure, ThrowingRunnable body) {
        Thread thread = new Thread(() -> {
            connectContext.setThreadLocalInfo();
            try {
                body.run();
            } catch (Throwable e) {
                failure.compareAndSet(null, e);
            }
        }, name);
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    // Waits until the lock has the given number of threads waiting for it, and fails after 10 s: without the waiting
    // threads the race the caller sets up does not happen, and its checks would pass without testing it.
    private static void awaitQueued(ReentrantReadWriteLock lock, int threads) {
        long deadline = System.currentTimeMillis() + 10000;
        while (lock.getQueueLength() < threads) {
            if (System.currentTimeMillis() >= deadline) {
                Assertions.fail("the lock did not get " + threads + " waiting threads in 10 s, it has "
                        + lock.getQueueLength());
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
        }
    }

    // CoordinatedRoundExecutor.abort
    private static void abortAsTheExecutor(Model m, Round r, String reason) throws Exception {
        txnMgr().abortTransaction(m.job.getDbId(), r.task.getTxnId(), reason, Collections.emptyList(),
                Collections.emptyList(), new RLTaskTxnCommitAttachment(attachment(r.task, new HashMap<>(), 0, 0)));
    }

    private static void stopJob(Model m) throws Exception {
        m.job.updateState(RoutineLoadJob.JobState.STOPPED,
                new ErrorReason(InternalErrorCode.MANUAL_STOP_ERR, "stopped by the test"));
    }

    private static void pauseJob(Model m) throws Exception {
        m.job.updateState(RoutineLoadJob.JobState.PAUSED,
                new ErrorReason(InternalErrorCode.MANUAL_PAUSE_ERR, "paused by the test"));
    }

    private static void assertJobLockFree(Model m, List<Thread> threads, AtomicReference<Throwable> failure,
                                          String when) throws InterruptedException {
        for (Thread thread : threads) {
            thread.join(30000);
            Assertions.assertFalse(thread.isAlive(), () -> m.describe("the " + thread.getName() + " still waits when "
                    + when));
        }
        Assertions.assertNull(failure.get(), () -> m.describe("a thread failed when " + when + ": " + failure.get()));
        Assertions.assertFalse(m.job.lock.isWriteLocked(), () -> m.describe("the job lock is left held by "
                + m.job.lock.getOwner() + " when " + when + ": the scheduler of the routine loads would wait for it "
                + "forever"));
    }

    // A job lock left held by a thread that ended would block the aborts of the cleanup in beforeAborted: the cleanup
    // runs without the callback.
    private static void cleanupWithoutTheJobLock(Model m) {
        GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getCallbackFactory().removeCallback(m.job.getId());
        m.cleanup();
    }

    // ---------------------------------------------------------------- exhaustive exploration

    @FunctionalInterface
    private interface Prefix {
        void apply(Model m) throws Exception;
    }

    /**
     * Explores every order of the abort callbacks after the scenario's failure, from a chain of {@code written}
     * written rounds R1..Rn behind which Rn+1 is queued, with up to one other step per path: replays each path from a
     * new job, since the job cannot be copied.
     */
    private int exploreOrders(String scenario, int written, Prefix trigger, Violations violations) throws Exception {
        Deque<List<Integer>> paths = new ArrayDeque<>();
        paths.push(new ArrayList<>());
        int explored = 0;
        while (!paths.isEmpty()) {
            List<Integer> path = paths.pop();
            if (++explored > MAX_PATHS_PER_SCENARIO) {
                violations.add("exploration", null, scenario + ": more than " + MAX_PATHS_PER_SCENARIO + " paths");
                return explored;
            }
            Model m = new Model(scenario, 0, violations);
            try {
                m.writtenChain(written);
                trigger.apply(m);
                int extras = 0;
                List<Step> steps = m.cascadeSteps(extras);
                for (int choice : path) {
                    Step step = steps.get(choice);
                    if (step.kind != Kind.ABORT) {
                        extras++;
                    }
                    m.apply(step);
                    if (m.broken) {
                        break;
                    }
                    steps = m.cascadeSteps(extras);
                }
                if (m.broken) {
                    continue;
                }
                if (steps.isEmpty() || path.size() >= 12) {
                    m.settle();
                    if (!m.broken) {
                        m.stop();
                    }
                    continue;
                }
                for (int i = steps.size() - 1; i >= 0; i--) {
                    List<Integer> next = new ArrayList<>(path);
                    next.add(i);
                    paths.push(next);
                }
            } catch (Throwable e) {
                violations.add("exception", m, describeException(e));
            } finally {
                m.cleanup();
            }
        }
        return explored;
    }

    private static String describeException(Throwable e) {
        StringBuilder s = new StringBuilder(e.toString());
        StackTraceElement[] frames = e.getStackTrace();
        for (int i = 0; i < Math.min(12, frames.length); i++) {
            s.append("\n      at ").append(frames[i]);
        }
        return s.toString();
    }

    // ---------------------------------------------------------------- the model

    private enum Phase {
        // in the scheduler's queue, without a txn
        QUEUED,
        // the scheduler found it in the job and is about to take its slots and begin its txn
        SCHEDULING,
        // its instances consume
        CONSUMING,
        // its data is written; it waits for the round before it to commit, then commits
        WRITTEN,
        // its executor aborts its txn, whose callback is still to run
        ABORTING,
        // it failed to plan and waits, with its txn, for the round before it to commit, to run in the classic way
        CLASSIC_WAITING,
        // a BE runs it in the classic way and commits or aborts it on its own
        CLASSIC_RUNNING,
        // committed, not visible yet
        COMMITTED,
        // the scheduler dropped it with its txn open: only the txn manager ends that txn
        ORPHANED,
        DONE
    }

    private enum Kind {
        SCHEDULE, START, SCHEDULE_CLASSIC, FINISH, COMMIT, COMMIT_EARLY, WAIT_TIMEOUT, ABORT, TXN_TIMEOUT, VISIBLE,
        BE_COMMIT, BE_ABORT, TASK_TIMEOUT, PAUSE, RESUME, DEMOTE, RESCHEDULE, STOP
    }

    // how the instances of a round end, and how its commit goes
    private enum Outcome {
        NONE, OK, NO_DATA, FAILED, CALL_TIMEOUT, TIMED_OUT, FILTERED, NON_RETRYABLE, OFFSET_OUT_OF_RANGE, REJECTED,
        RATE_LIMITED
    }

    private static final class Round {
        final String name;
        final int index;
        final KafkaTaskInfo task;
        // where the round begins, as it was created
        final Map<Integer, Long> begin;
        Phase phase = Phase.QUEUED;
        // holds the slots of the instances while they consume
        CoordinatedRoundExecutor executor;
        // what the instances consumed, once written
        TRLTaskTxnCommitAttachment attachment;
        boolean written = false;
        String abortReason;
        boolean timedOut;
        TRLTaskTxnCommitAttachment abortAttachment;
        // a classic round the job gave up on for running too long; its BE may still end it
        boolean renewedByJob = false;
        // For diagnostics only: the transaction already running when a reset dropped this task.
        long droppedTxnId = -1;
        int committedEpoch = -1;
        // the order of its commit among those of the job
        long commitSeq = -1;

        Round(int index, KafkaTaskInfo task) {
            this.index = index;
            this.name = "R" + index;
            this.task = task;
            this.begin = new TreeMap<>(task.getPartitionIdToOffset());
        }

        void abortWith(String reason, boolean timedOut, TRLTaskTxnCommitAttachment attachment) {
            this.phase = Phase.ABORTING;
            this.abortReason = reason;
            this.timedOut = timedOut;
            this.abortAttachment = attachment;
        }

        @Override
        public String toString() {
            return name;
        }
    }

    private static final class Step {
        final Kind kind;
        final Round round;
        final Outcome outcome;
        final double weight;

        Step(Kind kind, Round round, Outcome outcome, double weight) {
            this.kind = kind;
            this.round = round;
            this.outcome = outcome;
            this.weight = weight;
        }

        @Override
        public String toString() {
            return kind + (outcome == Outcome.NONE ? "" : "/" + outcome) + (round == null ? "" : " " + round.name);
        }
    }

    // the violations of the model's checks, the first of each kind with the steps that reproduce it
    private static final class Violations {
        private final Map<String, String> first = new LinkedHashMap<>();
        private final Map<String, Integer> counts = new LinkedHashMap<>();

        void add(String kind, Model m, String message) {
            counts.merge(kind, 1, Integer::sum);
            if (!first.containsKey(kind)) {
                first.put(kind, m == null ? message : m.describe(message));
            }
            if (m != null) {
                m.violated(kind);
            }
        }

        void assertNone() {
            if (first.isEmpty()) {
                return;
            }
            StringBuilder report = new StringBuilder("the coordinated rounds broke their invariants:");
            for (Map.Entry<String, String> entry : first.entrySet()) {
                report.append("\n\n[").append(entry.getKey()).append("] ").append(counts.get(entry.getKey()))
                        .append(" time(s), first:\n").append(entry.getValue());
            }
            Assertions.fail(report.toString());
        }
    }

    private final class Model {
        final String label;
        final Random random;
        final Violations violations;
        final KafkaRoutineLoadJob job;
        final Map<UUID, Round> rounds = new LinkedHashMap<>();
        final List<String> trace = new ArrayList<>();
        final Set<String> reported = new HashSet<>();
        int queuedSeen;
        int epoch;
        long committedRows = 0;
        long commits = 0;
        Map<Integer, Long> lastProgress;
        int slowCommitSteps = 0;
        boolean broken = false;

        Model(String label, long seed, Violations violations) throws Exception {
            this.label = label;
            this.random = new Random(seed);
            this.violations = violations;
            routineLoadMgr.clearBeTaskSlot();
            queuedSeen = queued.size();
            String name = "model_job_" + (jobNum++);
            String sql = "CREATE ROUTINE LOAD " + DB + "." + name + " ON t1 PROPERTIES (\"execution_mode\"=\"coordinated\", "
                    + "\"max_filter_ratio\"=\"0.5\", \"task_consume_second\"=\"3\", \"task_timeout_second\"=\"3600\") "
                    + "FROM KAFKA (\"kafka_broker_list\"=\"127.0.0.1:9092\", \"kafka_topic\"=\"topic1\", "
                    + "\"kafka_partitions\"=\"0,1,2\", \"kafka_offsets\"=\"0,0,0\")";
            CreateRoutineLoadStmt stmt = (CreateRoutineLoadStmt) UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
            job = KafkaRoutineLoadJob.fromCreateStmt(stmt);
            GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getCallbackFactory().addCallback(job);
            Deencapsulation.setField(job, "currentKafkaPartitions", Lists.newArrayList(PARTITIONS));
            Deencapsulation.setField(job, "state", RoutineLoadJob.JobState.NEED_SCHEDULE);
            for (int partition : PARTITIONS) {
                job.setPartitionOffset(partition, SOURCE_END);
            }
            Deencapsulation.invoke(routineLoadMgr, "unprotectedAddJob", job);
            job.divideRoutineLoadJob(1);
            epoch = resets;
            adopt();
            lastProgress = progress();
        }

        // ------------------------------------------------ steps

        Step step(Kind kind, String round, Outcome outcome) {
            Round r = round(round);
            Assertions.assertNotNull(r, () -> describe("no round " + round));
            return new Step(kind, r, outcome, 1);
        }

        Step jobStep(Kind kind) {
            return new Step(kind, null, Outcome.NONE, 1);
        }

        Round round(String name) {
            for (Round r : rounds.values()) {
                if (r.name.equals(name)) {
                    return r;
                }
            }
            return null;
        }

        // R1..Rn written, R1 free to commit and every other one waiting for the round before it, Rn+1 queued
        void writtenChain(int n) throws Exception {
            for (int i = 1; i <= n; i++) {
                apply(step(Kind.SCHEDULE, "R" + i, Outcome.NONE));
                apply(step(Kind.START, "R" + i, Outcome.NONE));
                apply(step(Kind.FINISH, "R" + i, Outcome.OK));
            }
        }

        // the steps the exploration of callback orders branches on: every abort, and while extras is 0, one other step
        List<Step> cascadeSteps(int extras) {
            List<Step> steps = new ArrayList<>();
            for (Step step : enabled()) {
                if (step.kind == Kind.ABORT) {
                    steps.add(step);
                } else if (extras == 0 && isProgress(step)) {
                    steps.add(step);
                }
            }
            return steps;
        }

        private boolean isProgress(Step step) {
            switch (step.kind) {
                case SCHEDULE:
                case START:
                case VISIBLE:
                case SCHEDULE_CLASSIC:
                    return step.kind != Kind.SCHEDULE_CLASSIC || step.round.phase == Phase.CLASSIC_WAITING;
                case FINISH:
                case COMMIT:
                case BE_COMMIT:
                    return step.outcome == Outcome.OK;
                default:
                    return false;
            }
        }

        void randomStep() throws Exception {
            List<Step> steps = enabled();
            if (steps.isEmpty()) {
                return;
            }
            if (slowCommitSteps > 0) {
                slowCommitSteps--;
            } else if (random.nextDouble() < 0.06) {
                slowCommitSteps = 4 + random.nextInt(12);
            }
            double total = 0;
            for (Step step : steps) {
                total += step.weight;
            }
            double x = random.nextDouble() * total;
            Step chosen = steps.get(steps.size() - 1);
            for (Step step : steps) {
                x -= step.weight;
                if (x < 0) {
                    chosen = step;
                    break;
                }
            }
            apply(chosen);
        }

        // Ends every round in flight without starting new ones, as the threads of the FE would, then checks that
        // nothing is left behind.
        void settle() throws Exception {
            for (int i = 0; i < 500 && !broken; i++) {
                Step next = null;
                int best = Integer.MAX_VALUE;
                for (Step step : enabled()) {
                    int rank = settleRank(step);
                    if (rank < best) {
                        best = rank;
                        next = step;
                    }
                }
                if (next == null) {
                    checkSettled();
                    return;
                }
                apply(next);
            }
            if (!broken) {
                violations.add("liveness", this, "the rounds did not settle");
            }
        }

        private int settleRank(Step step) {
            switch (step.kind) {
                case ABORT:
                    return 0;
                case VISIBLE:
                    return 1;
                case COMMIT:
                    return step.outcome == Outcome.OK ? 2 : Integer.MAX_VALUE;
                case BE_COMMIT:
                    return 3;
                case FINISH:
                    return step.outcome == Outcome.OK ? 4 : Integer.MAX_VALUE;
                case START:
                    return 5;
                case SCHEDULE_CLASSIC:
                    return step.round.phase == Phase.CLASSIC_WAITING ? 6 : Integer.MAX_VALUE;
                case TXN_TIMEOUT:
                    return step.round.phase == Phase.ORPHANED ? 7 : Integer.MAX_VALUE;
                default:
                    return Integer.MAX_VALUE;
            }
        }

        List<Step> enabled() {
            normalize();
            List<Step> steps = new ArrayList<>();
            boolean slow = slowCommitSteps > 0;
            List<RoutineLoadTaskInfo> tasks = tasks();
            for (Round r : rounds.values()) {
                switch (r.phase) {
                    case QUEUED:
                        steps.add(new Step(Kind.SCHEDULE, r, Outcome.NONE, 8));
                        steps.add(new Step(Kind.SCHEDULE_CLASSIC, r, Outcome.NONE, 0.4));
                        break;
                    case SCHEDULING:
                        steps.add(new Step(Kind.START, r, Outcome.NONE, 8));
                        break;
                    case CONSUMING:
                        steps.add(new Step(Kind.FINISH, r, Outcome.OK, 10));
                        steps.add(new Step(Kind.FINISH, r, Outcome.NO_DATA, 0.7));
                        steps.add(new Step(Kind.FINISH, r, Outcome.FAILED, 1));
                        steps.add(new Step(Kind.FINISH, r, Outcome.CALL_TIMEOUT, 0.3));
                        steps.add(new Step(Kind.FINISH, r, Outcome.TIMED_OUT, 0.5));
                        steps.add(new Step(Kind.FINISH, r, Outcome.FILTERED, 0.08));
                        steps.add(new Step(Kind.FINISH, r, Outcome.NON_RETRYABLE, 0.08));
                        steps.add(new Step(Kind.FINISH, r, Outcome.OFFSET_OUT_OF_RANGE, 0.08));
                        addTxnTimeout(steps, r);
                        break;
                    case WRITTEN:
                        if (isPreviousCommitted(r)) {
                            steps.add(new Step(Kind.COMMIT, r, Outcome.OK, slow ? 0.2 : 10));
                            steps.add(new Step(Kind.COMMIT, r, Outcome.REJECTED, 1));
                            steps.add(new Step(Kind.COMMIT, r, Outcome.RATE_LIMITED, 0.4));
                        } else {
                            steps.add(new Step(Kind.WAIT_TIMEOUT, r, Outcome.NONE, 0.3));
                            steps.add(new Step(Kind.COMMIT_EARLY, r, Outcome.NONE, 0.2));
                        }
                        addTxnTimeout(steps, r);
                        break;
                    case ABORTING:
                        steps.add(new Step(Kind.ABORT, r, Outcome.NONE, 8));
                        addTxnTimeout(steps, r);
                        break;
                    case CLASSIC_WAITING:
                        steps.add(new Step(Kind.SCHEDULE_CLASSIC, r, Outcome.NONE, 4));
                        addTxnTimeout(steps, r);
                        break;
                    case CLASSIC_RUNNING:
                        steps.add(new Step(Kind.BE_COMMIT, r, Outcome.OK, slow ? 0.2 : 6));
                        steps.add(new Step(Kind.BE_ABORT, r, Outcome.NONE, 0.5));
                        if (!r.renewedByJob && tasks.contains(r.task)) {
                            steps.add(new Step(Kind.TASK_TIMEOUT, r, Outcome.NONE, 0.3));
                        }
                        addTxnTimeout(steps, r);
                        break;
                    case COMMITTED:
                        // the txns of a table become visible in the order they committed
                        if (r == firstInvisible()) {
                            steps.add(new Step(Kind.VISIBLE, r, Outcome.NONE, slow ? 1 : 6));
                        }
                        break;
                    case ORPHANED:
                        addTxnTimeout(steps, r);
                        break;
                    default:
                        break;
                }
            }
            RoutineLoadJob.JobState state = job.getState();
            if (state == RoutineLoadJob.JobState.RUNNING) {
                steps.add(new Step(Kind.PAUSE, null, Outcome.NONE, 0.15));
                steps.add(new Step(Kind.DEMOTE, null, Outcome.NONE, 0.08));
                steps.add(new Step(Kind.RESCHEDULE, null, Outcome.NONE, 0.08));
            } else if (state == RoutineLoadJob.JobState.PAUSED) {
                steps.add(new Step(Kind.RESUME, null, Outcome.NONE, 3));
            }
            if (!state.isFinalState()) {
                // STOP ROUTINE LOAD, or the table dropped, with rounds in flight; the walk goes on with them
                steps.add(new Step(Kind.STOP, null, Outcome.NONE, 0.03));
                steps.add(new Step(Kind.STOP, null, Outcome.FAILED, 0.02));
            }
            return steps;
        }

        private void addTxnTimeout(List<Step> steps, Round r) {
            if (isOpen(r)) {
                steps.add(new Step(Kind.TXN_TIMEOUT, r, Outcome.NONE, r.phase == Phase.ORPHANED ? 2 : 0.15));
            }
        }

        // An executor waiting for the round before it wakes up once that round aborted, and aborts its own round.
        private void normalize() {
            for (Round r : rounds.values()) {
                if (r.phase == Phase.WRITTEN && r.task.isRoundDoomed()) {
                    r.abortWith(CoordinatedRoundExecutor.PREVIOUS_ROUND_ABORTED, false, r.attachment);
                }
            }
        }

        private Round firstInvisible() {
            Round first = null;
            for (Round r : rounds.values()) {
                if (r.phase == Phase.COMMITTED && (first == null || r.commitSeq < first.commitSeq)) {
                    first = r;
                }
            }
            return first;
        }

        private boolean isPreviousCommitted(Round r) {
            CompletableFuture<Boolean> previous = r.task.getPreviousRoundCommitted();
            return previous == null || Boolean.TRUE.equals(previous.getNow(null));
        }

        // Snapshot only explicit job changes that clear tasks but keep the commit callback registered.
        private Map<Round, Long> beforeReset(Kind kind) {
            if (commitWarnings == null || (kind != Kind.PAUSE && kind != Kind.RESCHEDULE && kind != Kind.DEMOTE)) {
                return Map.of();
            }
            commitWarnings.lastReset = null;
            Map<Round, Long> running = new HashMap<>();
            for (RoutineLoadTaskInfo task : tasks()) {
                Round round = rounds.get(task.getId());
                if (round != null && round.task == task && task.getTxnId() > 0) {
                    running.put(round, task.getTxnId());
                }
            }
            return running;
        }

        void apply(Step step) throws Exception {
            trace.add(step.toString());
            Round r = step.round;
            Map<Round, Long> running = beforeReset(step.kind);
            switch (step.kind) {
                case SCHEDULE:
                    schedule(r);
                    break;
                case START:
                    start(r);
                    break;
                case SCHEDULE_CLASSIC:
                    scheduleClassic(r);
                    break;
                case FINISH:
                    finish(r, step.outcome);
                    break;
                case COMMIT:
                    commit(r, step.outcome);
                    break;
                case COMMIT_EARLY:
                    commitEarly(r);
                    break;
                case WAIT_TIMEOUT:
                    r.abortWith(CoordinatedRoundExecutor.PREVIOUS_ROUND_NOT_COMMITTED_IN_TIME, true, r.attachment);
                    break;
                case ABORT:
                    abort(r);
                    break;
                case TXN_TIMEOUT:
                    txnTimeout(r);
                    break;
                case VISIBLE:
                    visible(r);
                    break;
                case BE_COMMIT:
                    beCommit(r);
                    break;
                case BE_ABORT:
                    beAbort(r);
                    break;
                case TASK_TIMEOUT:
                    taskTimeout(r);
                    break;
                case PAUSE:
                    job.updateState(RoutineLoadJob.JobState.PAUSED,
                            new ErrorReason(InternalErrorCode.MANUAL_PAUSE_ERR, "paused by the model"));
                    break;
                case RESUME:
                case RESCHEDULE:
                    // RESUME ROUTINE LOAD, or a change of the Kafka partitions, and the job scheduler dividing the job
                    job.updateState(RoutineLoadJob.JobState.NEED_SCHEDULE, null);
                    job.divideRoutineLoadJob(1);
                    break;
                case DEMOTE:
                    // the leader steps down, and a leader in the same process divides the job again
                    job.resetToLastDurableStateOnDemotion();
                    job.divideRoutineLoadJob(1);
                    break;
                case STOP:
                    if (step.outcome == Outcome.FAILED) {
                        job.updateState(RoutineLoadJob.JobState.CANCELLED,
                                new ErrorReason(InternalErrorCode.TABLE_ERR, "table not exist"));
                    } else {
                        job.updateState(RoutineLoadJob.JobState.STOPPED,
                                new ErrorReason(InternalErrorCode.MANUAL_STOP_ERR, "stopped by the model"));
                    }
                    break;
                default:
                    Assertions.fail("unknown step " + step);
            }
            if (!running.isEmpty() && commitWarnings.lastReset != null
                    && commitWarnings.lastReset == job.getCoordinatedRoundState()) {
                List<RoutineLoadTaskInfo> remaining = tasks();
                running.forEach((round, txnId) -> {
                    if (!remaining.contains(round.task)) {
                        round.droppedTxnId = txnId;
                    }
                });
            }
            epoch = resets;
            adopt();
            check();
        }

        // RoutineLoadTaskScheduler.scheduleOneTask drops a round the job no longer has
        private void schedule(Round r) {
            r.phase = routineLoadMgr.checkTaskInJob(job.getId(), r.task.getId()) ? Phase.SCHEDULING : Phase.DONE;
        }

        // the scheduler takes the slots of the instances, begins the txn and starts the executor, as
        // RoutineLoadTaskScheduler.scheduleOneTask and CoordinatedRoundExecutor.execute do
        private void start(Round r) throws Exception {
            KafkaTaskInfo task = r.task;
            CoordinatedRoundExecutor executor = new CoordinatedRoundExecutor(task, routineLoadMgr);
            Assertions.assertTrue(executor.canRunCoordinated());
            if (!executor.allocateInstances()) {
                // no free slot: the scheduler puts the round back
                r.phase = Phase.QUEUED;
                return;
            }
            task.beginTxn();
            task.setExecutionPath(RoutineLoadExecutionMode.COORDINATED);
            job.getCoordinatedRoundState().onRoundScheduled(RoutineLoadExecutionMode.COORDINATED,
                    executor.getInstanceNum());
            long nowMs = System.currentTimeMillis();
            task.setExecuteStartTimeMs(nowMs);
            task.setRoundStartMs(nowMs);
            task.setRoundConsumeMs(job.getMaxConsumeDurationMs());
            r.executor = executor;
            r.phase = Phase.CONSUMING;
            if (task.isRoundDoomed()) {
                // a round whose previous round aborted already does not run its instances
                releaseInstances(r);
                r.abortWith(CoordinatedRoundExecutor.PREVIOUS_ROUND_ABORTED, false, null);
            }
        }

        private void releaseInstances(Round r) {
            if (r.executor != null) {
                r.executor.releaseInstances();
                r.executor = null;
            }
        }

        // how the instances of a round end, as CoordinatedRoundExecutor.execute sees it
        private void finish(Round r, Outcome outcome) {
            KafkaTaskInfo task = r.task;
            releaseInstances(r);
            if (outcome == Outcome.TIMED_OUT) {
                r.abortWith("routine load round did not finish in " + task.getTimeoutMs() / 1000 + "s", true, null);
                return;
            }
            if (task.isRoundDoomed()) {
                r.abortWith(CoordinatedRoundExecutor.PREVIOUS_ROUND_ABORTED, false, null);
                return;
            }
            switch (outcome) {
                case FAILED:
                    r.abortWith("consumer of partition 1 failed: injected", false, null);
                    return;
                case CALL_TIMEOUT:
                    // a call between the nodes that timed out, which counts as running out of time
                    r.abortWith("[E1008]Reached timeout=2500ms", true, null);
                    return;
                case NON_RETRYABLE:
                    r.abortWith("primary key size exceed the limit.", false, null);
                    return;
                case OFFSET_OUT_OF_RANGE:
                    r.abortWith("Offset out of range, partition 0, offset " + r.begin.get(0), false, null);
                    return;
                default:
                    break;
            }
            Map<Integer, Long> consumed = new HashMap<>();
            long rows = 0;
            for (int partition : PARTITIONS) {
                long n = outcome == Outcome.NO_DATA ? 0 : 1 + (r.index + partition) % 4;
                consumed.put(partition, r.begin.get(partition) + n - 1);
                rows += n;
            }
            if (outcome == Outcome.NO_DATA) {
                r.abortWith(CoordinatedRoundExecutor.NO_DATA_CONSUMED, false, attachment(task, consumed, 0, 0));
                return;
            }
            if (outcome == Outcome.FILTERED) {
                // more than max_filter_ratio of the rows filtered: the job pauses
                r.abortWith(TxnStatusChangeReason.FILTERED_ROWS.toString(), false,
                        attachment(task, consumed, rows / 4, rows - rows / 4));
                return;
            }
            r.attachment = attachment(task, consumed, rows, 0);
            r.written = true;
            r.phase = Phase.WRITTEN;
            Map<Integer, Long> nextOffsets = new HashMap<>();
            for (Map.Entry<Integer, Long> entry : consumed.entrySet()) {
                nextOffsets.put(entry.getKey(), entry.getValue() + 1);
            }
            job.onCoordinatedRoundWritten(task, nextOffsets);
        }

        // Predict only the missing-task branch of RoutineLoadJob.executeBeforeCheck, never a commit-order failure.
        private String expectedRejection(Round r) {
            KafkaTaskInfo task = r.task;
            long txnId = task.getTxnId();
            if (txnId <= 0 || txnId != r.droppedTxnId || task.getJob() != job || task.getLabel() == null
                    || r.phase != Phase.WRITTEN || !task.isExecutedCoordinated()) {
                return null;
            }
            for (RoutineLoadTaskInfo current : tasks()) {
                if (current.getTxnId() == txnId || current.equals(task)) {
                    return null;
                }
            }
            TransactionState state = txnMgr().getTransactionState(job.getDbId(), txnId);
            if (state == null || state.getTransactionId() != txnId || !task.getLabel().equals(state.getLabel())
                    || !state.getCallbackId().equals(List.of(job.getId()))
                    || txnMgr().getCallbackFactory().getCallback(job.getId()) != job) {
                return null;
            }
            TransactionStatus status = state.getTransactionStatus();
            if (status != TransactionStatus.PREPARE && status != TransactionStatus.PREPARED) {
                return null;
            }
            return "txn " + txnId + " could not be " + TransactionStatus.COMMITTED
                    + " while task " + state.getLabel() + " has been aborted.";
        }

        // the executor commits once the round before it committed
        private void commit(Round r, Outcome outcome) {
            if (outcome == Outcome.REJECTED) {
                r.abortWith("failed to commit: injected rejection", false, r.attachment);
                return;
            }
            if (outcome == Outcome.RATE_LIMITED) {
                r.abortWith("the commit rate of the table is limited until " + (System.currentTimeMillis() + 60000),
                        false, r.attachment);
                return;
            }
            Map<Integer, Long> before = progress();
            CommitWarnings warnings = commitWarnings;
            if (warnings != null) {
                warnings.expected = expectedRejection(r);
            }
            try {
                try {
                    txnMgr().retryCommitOnRateLimitExceededInterruptibly(db, r.task.getTxnId(), Collections.emptyList(),
                            Collections.emptyList(), new RLTaskTxnCommitAttachment(r.attachment), COMMIT_WAIT_MS);
                } finally {
                    if (warnings != null) {
                        warnings.expected = null;
                    }
                }
            } catch (Exception e) {
                r.abortWith("failed to commit: " + e.getMessage(), false, r.attachment);
                return;
            }
            committed(r, before);
            // What CoordinatedRoundExecutor.assessCatchUp finds: every fourth round left the job far behind, which
            // grows the parallelism, so that later rounds run several instances and take several slots.
            boolean behind = r.index % 4 == 0;
            r.task.setCaughtUpAfterRound(!behind);
            r.task.setFarBehindAfterRound(behind);
            r.task.setRoundRates(r.attachment.getLoadedRows(), r.attachment.getLoadedBytes());
            job.onCoordinatedRoundPaced(r.task, System.currentTimeMillis());
        }

        // no round may commit before the round it starts from
        private void commitEarly(Round r) {
            try {
                txnMgr().retryCommitOnRateLimitExceededInterruptibly(db, r.task.getTxnId(), Collections.emptyList(),
                        Collections.emptyList(), new RLTaskTxnCommitAttachment(r.attachment), COMMIT_WAIT_MS);
            } catch (Exception e) {
                return;
            }
            violations.add("commit order", this, r + " committed before the round before it committed");
            r.phase = Phase.COMMITTED;
        }

        // CoordinatedRoundExecutor.abort
        private void abort(Round r) {
            KafkaTaskInfo task = r.task;
            task.setRoundTimedOut(r.timedOut);
            TRLTaskTxnCommitAttachment attachment = r.abortAttachment != null ? r.abortAttachment.deepCopy()
                    : attachment(task, new HashMap<>(), 0, 0);
            if (r.abortReason.contains("primary key size exceed the limit.")) {
                attachment.setNonRetryable(true);
            }
            try {
                txnMgr().abortTransaction(job.getDbId(), task.getTxnId(), r.abortReason, Collections.emptyList(),
                        Collections.emptyList(), new RLTaskTxnCommitAttachment(attachment));
            } catch (Exception e) {
                // the executor logs it and goes on: the txn was aborted already, by the txn manager
            }
            r.phase = Phase.DONE;
        }

        // the txn manager aborts a txn that timed out; whoever runs the round goes on until it finds out
        private void txnTimeout(Round r) {
            try {
                txnMgr().abortTransaction(job.getDbId(), r.task.getTxnId(), DatabaseTransactionMgr.TXN_TIMEOUT_BY_MANAGER);
            } catch (Exception e) {
                violations.add("exception", this, "the txn manager failed to abort the txn of " + r + ": " + e);
            }
            if (r.phase == Phase.ORPHANED) {
                r.phase = Phase.DONE;
            }
        }

        private void visible(Round r) {
            TransactionState state = txnMgr().getTransactionState(job.getDbId(), r.task.getTxnId());
            job.afterVisible(state);
            r.phase = Phase.DONE;
        }

        // RoutineLoadTaskScheduler.scheduleOneTask, whose coordinated round fails to plan and runs in the classic way
        private void scheduleClassic(Round r) throws Exception {
            int sentBefore = classicTasksSent;
            scheduler.scheduleOneTask(r.task);
            if (classicTasksSent > sentBefore) {
                r.phase = Phase.CLASSIC_RUNNING;
            } else if (r.task.getTxnId() == -1L) {
                // dropped from the job, or put back for want of a slot
                r.phase = routineLoadMgr.checkTaskInJob(job.getId(), r.task.getId()) ? Phase.QUEUED : Phase.DONE;
            } else if (!isOpen(r)) {
                // it aborted with the round before it
                r.phase = Phase.DONE;
            } else if (!routineLoadMgr.checkTaskInJob(job.getId(), r.task.getId())) {
                r.phase = Phase.ORPHANED;
            } else {
                // it waits, with its txn, for the round before it to commit
                r.phase = Phase.CLASSIC_WAITING;
            }
        }

        // the BE commits a classic round on its own, and aborts it if the commit fails
        private void beCommit(Round r) {
            KafkaTaskInfo task = r.task;
            Map<Integer, Long> consumed = new HashMap<>();
            long rows = 0;
            for (int partition : PARTITIONS) {
                long n = 1 + (r.index + partition) % 3;
                consumed.put(partition, r.begin.get(partition) + n - 1);
                rows += n;
            }
            TRLTaskTxnCommitAttachment attachment = attachment(task, consumed, rows, 0);
            Map<Integer, Long> before = progress();
            try {
                txnMgr().retryCommitOnRateLimitExceeded(db, task.getTxnId(), Collections.emptyList(),
                        Collections.emptyList(), new RLTaskTxnCommitAttachment(attachment), COMMIT_WAIT_MS);
            } catch (Exception e) {
                abortOnBe(r, "failed to commit on the BE: " + e.getMessage());
                return;
            }
            r.attachment = attachment;
            committed(r, before);
        }

        private void beAbort(Round r) {
            abortOnBe(r, "consumer failed on the BE: injected");
        }

        private void abortOnBe(Round r, String reason) {
            try {
                txnMgr().abortTransaction(job.getDbId(), r.task.getTxnId(), reason, Collections.emptyList(),
                        Collections.emptyList(), new RLTaskTxnCommitAttachment(attachment(r.task, new HashMap<>(), 0, 0)));
            } catch (Exception e) {
                // aborted already by the txn manager
            }
            r.phase = Phase.DONE;
        }

        // RoutineLoadJob.processTimeoutTasks gives up on a classic round that runs too long and renews it
        private void taskTimeout(Round r) {
            r.task.setExecuteStartTimeMs(System.currentTimeMillis() - r.task.getTimeoutMs() - 1000);
            job.processTimeoutTasks();
            r.renewedByJob = true;
        }

        private void committed(Round r, Map<Integer, Long> before) {
            Map<Integer, Long> consumed = r.attachment.getKafkaRLTaskProgress().getPartitionCmtOffset();
            Map<Integer, Long> after = progress();
            for (Map.Entry<Integer, Long> entry : consumed.entrySet()) {
                int partition = entry.getKey();
                // A round begins where the committed progress is: beginning before it loads committed data again,
                // beginning after it skips data.
                if (!r.begin.get(partition).equals(before.get(partition))) {
                    violations.add("committed ranges", this, r + " committed partition " + partition + " from offset "
                            + r.begin.get(partition) + " while the committed progress was at " + before.get(partition));
                    return;
                }
                if (after.get(partition) != entry.getValue() + 1) {
                    violations.add("committed ranges", this, r + " committed partition " + partition + " up to offset "
                            + entry.getValue() + " but the progress is at " + after.get(partition));
                    return;
                }
            }
            committedRows += r.attachment.getLoadedRows();
            r.phase = Phase.COMMITTED;
            r.committedEpoch = epoch;
            r.commitSeq = commits++;
        }

        // ------------------------------------------------ checks

        void check() {
            if (broken) {
                return;
            }
            List<RoutineLoadTaskInfo> tasks = tasks();
            Map<Integer, Long> progress = progress();

            // Nothing holds the job lock between two steps: the scheduler of the routine loads takes the lock of every
            // job, so a lock left held stops every routine load of the FE.
            if (job.lock.isWriteLocked() || job.lock.getReadLockCount() > 0) {
                violations.add("job lock", this, "the job lock is left held after the step");
                return;
            }

            // every task of the job is a round someone runs
            for (RoutineLoadTaskInfo task : tasks) {
                Round r = rounds.get(task.getId());
                if (r == null) {
                    violations.add("stray task", this, "the job holds a task that was never queued");
                    return;
                }
                if (r.phase == Phase.DONE || r.phase == Phase.ORPHANED) {
                    violations.add("stray task", this, "the job holds " + r + ", which ended (" + r.phase + ")");
                    return;
                }
            }
            if (job.getState() == RoutineLoadJob.JobState.RUNNING && tasks.isEmpty()) {
                violations.add("liveness", this, "the running job has no round");
                return;
            }

            // one chain of rounds, from the committed progress
            List<RoutineLoadTaskInfo> live = new ArrayList<>();
            for (RoutineLoadTaskInfo task : tasks) {
                if (!task.isRoundDoomed() && task.getTxnStatus() != TransactionStatus.COMMITTED) {
                    live.add(task);
                }
            }
            List<RoutineLoadTaskInfo> heads = new ArrayList<>();
            for (RoutineLoadTaskInfo task : live) {
                CompletableFuture<Boolean> previous = task.getPreviousRoundCommitted();
                if (previous == null || Boolean.TRUE.equals(previous.getNow(null))) {
                    heads.add(task);
                    continue;
                }
                RoutineLoadTaskInfo before = null;
                for (RoutineLoadTaskInfo other : tasks) {
                    if (other.getRoundCommitted() == previous) {
                        before = other;
                    }
                }
                if (before == null || before.getNextRound() != task) {
                    violations.add("chain", this, name(task) + " waits for a round the job does not chain it to");
                    return;
                }
            }
            if (heads.size() > 1) {
                violations.add("chain", this, "the job runs " + heads.size() + " chains of rounds: " + names(heads));
                return;
            }
            for (RoutineLoadTaskInfo head : heads) {
                Map<Integer, Long> begin = ((KafkaTaskInfo) head).getPartitionIdToOffset();
                for (int partition : PARTITIONS) {
                    if (!progress.get(partition).equals(begin.get(partition))) {
                        violations.add("chain", this, "the chain begins at " + name(head) + " from " + begin
                                + ", not at the committed progress " + progress);
                        return;
                    }
                }
            }

            // the progress never moves back, and every committed row counts once
            for (int partition : PARTITIONS) {
                if (progress.get(partition) < lastProgress.get(partition)) {
                    violations.add("progress", this, "the progress of partition " + partition + " moved back from "
                            + lastProgress.get(partition) + " to " + progress.get(partition));
                    return;
                }
            }
            lastProgress = progress;
            long totalRows = Deencapsulation.<Long>getField(job, "totalRows");
            if (totalRows != committedRows) {
                violations.add("rows", this, "the job counts " + totalRows + " rows, its rounds committed "
                        + committedRows);
                return;
            }

            // the slots held are those of the instances that consume and of the classic tasks on a BE
            int expectedSlots = 0;
            for (Round r : rounds.values()) {
                if (r.executor != null) {
                    expectedSlots += r.executor.getInstanceNum();
                }
            }
            for (RoutineLoadTaskInfo task : tasks) {
                if (!task.isExecutedCoordinated() && task.getBeId() != RoutineLoadTaskInfo.INVALID_BE_ID) {
                    expectedSlots++;
                }
            }
            int usedSlots = routineLoadMgr.getNodeTasksNum().values().stream().mapToInt(Integer::intValue).sum();
            if (usedSlots != expectedSlots) {
                violations.add("slots", this, usedSlots + " slots are taken, " + expectedSlots + " are in use");
                return;
            }

            // the bookkeeping of the pipeline knows only the rounds of the job that are in flight
            RoutineLoadTaskInfo waiting = Deencapsulation.getField(job, "waitingRound");
            if (waiting != null && !tasks.contains(waiting)) {
                softViolation("waiting round", "the job waits to start the round after " + name(waiting)
                        + ", which it no longer has");
            }
            Set<Long> expectedWritten = new HashSet<>();
            for (RoutineLoadTaskInfo task : tasks) {
                Round r = rounds.get(task.getId());
                if (r.written && isOpen(r)) {
                    expectedWritten.add(task.getTxnId());
                }
            }
            Set<Long> written = new HashSet<>(Deencapsulation.<Set<Long>>getField(job.getCoordinatedRoundState(),
                    "writtenTxnIds"));
            if (!written.equals(expectedWritten)) {
                softViolation("written rounds", "the job counts the rounds of txns " + txnNames(written)
                        + " as written and uncommitted, while those are " + txnNames(expectedWritten));
            }
            Set<Long> expectedCommitted = new HashSet<>();
            for (Round r : rounds.values()) {
                if (r.phase == Phase.COMMITTED && r.task.isExecutedCoordinated() && r.committedEpoch == epoch) {
                    expectedCommitted.add(r.task.getTxnId());
                }
            }
            Set<Long> committed = new HashSet<>(Deencapsulation.<Set<Long>>getField(job.getCoordinatedRoundState(),
                    "committedTxnIds"));
            if (!committed.equals(expectedCommitted)) {
                softViolation("committed rounds", "the job counts the rounds of txns " + txnNames(committed)
                        + " as committed and invisible, while those are " + txnNames(expectedCommitted));
            }
        }

        private void softViolation(String kind, String message) {
            if (reported.add(kind)) {
                violations.add(kind, this, message);
            }
        }

        // nothing is in flight any more: no txn of the job is left open, and a running job has its next round queued
        private void checkSettled() {
            for (Round r : rounds.values()) {
                if (isOpen(r)) {
                    violations.add("liveness", this, "the txn of " + r + " is left open (" + r.phase + ")");
                    return;
                }
            }
            if (job.getState() == RoutineLoadJob.JobState.RUNNING) {
                for (RoutineLoadTaskInfo task : tasks()) {
                    Round r = rounds.get(task.getId());
                    if (r.phase != Phase.QUEUED) {
                        violations.add("liveness", this, "settled with " + r + " in " + r.phase);
                        return;
                    }
                }
            }
        }

        void stop() throws Exception {
            if (!job.getState().isFinalState()) {
                job.updateState(RoutineLoadJob.JobState.STOPPED,
                        new ErrorReason(InternalErrorCode.MANUAL_STOP_ERR, "stopped by the model"));
            }
            epoch = resets;
            if (!tasks().isEmpty() || Deencapsulation.<RoutineLoadTaskInfo>getField(job, "waitingRound") != null) {
                violations.add("stray task", this, "the stopped job keeps rounds");
            }
            int usedSlots = routineLoadMgr.getNodeTasksNum().values().stream().mapToInt(Integer::intValue).sum();
            if (usedSlots != 0) {
                violations.add("slots", this, "the stopped job keeps " + usedSlots + " slots");
            }
        }

        void cleanup() {
            for (Round r : rounds.values()) {
                releaseInstances(r);
                if (isOpen(r)) {
                    try {
                        txnMgr().abortTransaction(job.getDbId(), r.task.getTxnId(), "the model ended");
                    } catch (Exception e) {
                        // aborted already
                    }
                }
            }
            GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getCallbackFactory().removeCallback(job.getId());
        }

        // ------------------------------------------------ helpers

        void violated(String kind) {
            if (!SOFT_VIOLATIONS.contains(kind)) {
                broken = true;
            }
        }

        private void adopt() {
            synchronized (queued) {
                while (queuedSeen < queued.size()) {
                    RoutineLoadTaskInfo task = queued.get(queuedSeen++);
                    if (task.getJob() == job && !rounds.containsKey(task.getId())) {
                        rounds.put(task.getId(), new Round(rounds.size() + 1, (KafkaTaskInfo) task));
                    }
                }
            }
        }

        private List<RoutineLoadTaskInfo> tasks() {
            List<RoutineLoadTaskInfo> tasks = Deencapsulation.getField(job, "routineLoadTaskInfoList");
            return new ArrayList<>(tasks);
        }

        private Map<Integer, Long> progress() {
            return new TreeMap<>(((KafkaProgress) job.getProgress()).getPartitionIdToOffset(PARTITIONS));
        }

        // A commit refused by the job moves the txn to PREPARED first; the txn manager aborts it like a PREPARE one.
        private boolean isOpen(Round r) {
            TransactionStatus status = txnStatus(r);
            return status == TransactionStatus.PREPARE || status == TransactionStatus.PREPARED;
        }

        private TransactionStatus txnStatus(Round r) {
            long txnId = r.task.getTxnId();
            if (txnId == -1L) {
                return TransactionStatus.UNKNOWN;
            }
            TransactionState state = txnMgr().getTransactionState(job.getDbId(), txnId);
            return state == null ? TransactionStatus.UNKNOWN : state.getTransactionStatus();
        }

        private String name(RoutineLoadTaskInfo task) {
            Round r = rounds.get(task.getId());
            return r == null ? "an unknown round" : r.name;
        }

        private String names(List<RoutineLoadTaskInfo> tasks) {
            List<String> names = new ArrayList<>();
            for (RoutineLoadTaskInfo task : tasks) {
                names.add(name(task) + ((KafkaTaskInfo) task).getPartitionIdToOffset());
            }
            return names.toString();
        }

        private String txnNames(Set<Long> txnIds) {
            List<String> names = new ArrayList<>();
            for (long txnId : txnIds) {
                String name = "txn " + txnId;
                for (Round r : rounds.values()) {
                    if (r.task.getTxnId() == txnId) {
                        name = r.name;
                    }
                }
                names.add(name);
            }
            Collections.sort(names);
            return names.toString();
        }

        String describe(String message) {
            StringBuilder s = new StringBuilder(label).append(": ").append(message).append("\n  steps: ")
                    .append(String.join(", ", trace)).append("\n  rounds:");
            List<RoutineLoadTaskInfo> tasks = tasks();
            for (Round r : rounds.values()) {
                s.append("\n    ").append(r.name).append(' ').append(r.phase).append(" from ").append(r.begin)
                        .append(", txn ").append(txnStatus(r))
                        .append(tasks.contains(r.task) ? ", in the job" : "")
                        .append(r.task.isRoundDoomed() ? ", doomed" : "")
                        .append(r.task.isRoundSuperseded() ? ", superseded" : "");
            }
            s.append("\n  progress: ").append(progress()).append(", job ").append(job.getState());
            return s.toString();
        }
    }

    private static GlobalTransactionMgr txnMgr() {
        return GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
    }

    // the commit attachment of a round, as CoordinatedRoundExecutor builds it from what the instances consumed
    private static TRLTaskTxnCommitAttachment attachment(KafkaTaskInfo task, Map<Integer, Long> consumed,
                                                         long loadedRows, long filteredRows) {
        TKafkaRLTaskProgress progress = new TKafkaRLTaskProgress();
        progress.setPartitionCmtOffset(new HashMap<>(consumed));
        progress.setPartitionCmtOffsetTimestamp(new HashMap<>());
        TRLTaskTxnCommitAttachment attachment = new TRLTaskTxnCommitAttachment();
        attachment.setLoadSourceType(TLoadSourceType.KAFKA);
        attachment.setId(new TUniqueId(task.getId().getMostSignificantBits(), task.getId().getLeastSignificantBits()));
        attachment.setJobId(task.getJobId());
        attachment.setKafkaRLTaskProgress(progress);
        attachment.setLoadedRows(loadedRows);
        attachment.setFilteredRows(filteredRows);
        attachment.setUnselectedRows(0);
        attachment.setLoadedBytes(loadedRows * 10);
        attachment.setReceivedBytes(loadedRows * 10);
        attachment.setLoadCostMs(1);
        return attachment;
    }
}
