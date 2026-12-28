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

package com.starrocks.load.pipe;

import com.google.common.base.Stopwatch;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.starrocks.authorization.AccessDeniedException;
import com.starrocks.authorization.PrivilegeType;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorReportException;
import com.starrocks.common.LabelAlreadyUsedException;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.fs.HdfsUtil;
import com.starrocks.load.pipe.filelist.FileListRepo;
import com.starrocks.load.pipe.filelist.FileListTableRepo;
import com.starrocks.load.pipe.filelist.RepoAccessor;
import com.starrocks.persist.AlterPipeLog;
import com.starrocks.persist.OperationType;
import com.starrocks.persist.PipeOpEntry;
import com.starrocks.persist.metablock.SRMetaBlockReader;
import com.starrocks.persist.metablock.SRMetaBlockReaderV2;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.ShowExecutor;
import com.starrocks.qe.ShowResultSet;
import com.starrocks.qe.SimpleExecutor;
import com.starrocks.scheduler.Constants;
import com.starrocks.scheduler.ExecuteOption;
import com.starrocks.scheduler.SubmitResult;
import com.starrocks.scheduler.Task;
import com.starrocks.scheduler.TaskManager;
import com.starrocks.scheduler.TaskRun;
import com.starrocks.scheduler.TaskRunBuilder;
import com.starrocks.scheduler.TaskRunExecutor;
import com.starrocks.scheduler.TaskRunManager;
import com.starrocks.scheduler.TaskRunScheduler;
import com.starrocks.scheduler.persist.TaskRunStatus;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.WarehouseManager;
import com.starrocks.service.ExecuteEnv;
import com.starrocks.service.FrontendServiceImpl;
import com.starrocks.sql.analyzer.AstToSQLBuilder;
import com.starrocks.sql.analyzer.Authorizer;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.BrokerDesc;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.pipe.AlterPipeClauseRetry;
import com.starrocks.sql.ast.pipe.AlterPipeStmt;
import com.starrocks.sql.ast.pipe.CreatePipeStmt;
import com.starrocks.sql.ast.pipe.DescPipeStmt;
import com.starrocks.sql.ast.pipe.DropPipeStmt;
import com.starrocks.sql.ast.pipe.PipeName;
import com.starrocks.sql.ast.pipe.ShowPipeStmt;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.thrift.TListPipeFilesParams;
import com.starrocks.thrift.TListPipeFilesResult;
import com.starrocks.thrift.TListPipesParams;
import com.starrocks.thrift.TResultBatch;
import com.starrocks.thrift.TUserIdentity;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.TransactionStateSnapshot;
import com.starrocks.transaction.TransactionStatus;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import com.starrocks.warehouse.DefaultWarehouse;
import com.starrocks.warehouse.Warehouse;
import mockit.Expectations;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.logging.log4j.util.Strings;
import org.apache.thrift.TException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Collectors;

public class PipeManagerTest {

    private static ConnectContext ctx;
    private static StarRocksAssert starRocksAssert;
    private static final String PIPE_TEST_DB = "pipe_test_db";

    @BeforeAll
    public static void setup() throws Exception {
        ctx = UtFrameUtils.initCtxForNewPrivilege(UserIdentity.ROOT);
        starRocksAssert = new StarRocksAssert(ctx);
        UtFrameUtils.createMinStarRocksCluster();
        UtFrameUtils.setUpForPersistTest();
        UtFrameUtils.addMockBackend(10002);
        UtFrameUtils.addMockBackend(10003);

        // create database
        starRocksAssert.withDatabase(PIPE_TEST_DB);
        ctx.setDatabase(PIPE_TEST_DB);

        // create table
        starRocksAssert.withTable(
                "create table tbl (col_int int, col_string string) properties('replication_num'='1') ");

        starRocksAssert.withTable(
                "create table tbl1 (col_int int, col_string string) properties('replication_num'='1') ");

        // Disable global scheduler
        GlobalStateMgr.getCurrentState().getPipeListener().setStop();
        GlobalStateMgr.getCurrentState().getPipeScheduler().setStop();
    }

    @AfterAll
    public static void tearDown() {
        UtFrameUtils.tearDownForPersisTest();
    }

    @AfterEach
    public void after() {
        long dbId = ctx.getGlobalStateMgr().getLocalMetastore().getDb(PIPE_TEST_DB).getId();
        PipeManager pm = ctx.getGlobalStateMgr().getPipeManager();
        pm.dropPipesOfDb(PIPE_TEST_DB, dbId);
    }

    private void createPipe(String sql) throws Exception {
        PipeManager pm = ctx.getGlobalStateMgr().getPipeManager();
        CreatePipeStmt createStmt = (CreatePipeStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        pm.createPipe(ctx, createStmt);
    }

    private void alterPipe(String sql) throws Exception {
        PipeManager pm = ctx.getGlobalStateMgr().getPipeManager();
        AlterPipeStmt createStmt = (AlterPipeStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        pm.alterPipe(createStmt);
    }

    private void dropPipe(String name) throws Exception {
        String sql = "drop pipe " + name;
        DropPipeStmt dropStmt = (DropPipeStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        PipeManager pm = ctx.getGlobalStateMgr().getPipeManager();
        pm.dropPipe(dropStmt);
    }

    private Pipe getPipe(String name) {
        PipeManager pm = ctx.getGlobalStateMgr().getPipeManager();
        return pm.mayGetPipe(new PipeName(PIPE_TEST_DB, name)).get();
    }

    private void resumePipe(String name) throws Exception {
        PipeManager pm = ctx.getGlobalStateMgr().getPipeManager();
        String sql = "alter pipe " + name + " resume";
        AlterPipeStmt alterStmt = (AlterPipeStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        pm.alterPipe(alterStmt);
    }

    private void suspendPipe(String name) throws Exception {
        PipeManager pm = ctx.getGlobalStateMgr().getPipeManager();
        String sql = "alter pipe " + name + " suspend";
        AlterPipeStmt alterStmt = (AlterPipeStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        pm.alterPipe(alterStmt);
    }

    private void waitPipeTaskFinish(String name) {
        Pipe pipe = getPipe(name);
        Stopwatch watch = Stopwatch.createStarted();
        while (pipe.getState() != Pipe.State.FINISHED) {
            if (watch.elapsed(TimeUnit.SECONDS) > 60) {
                Assertions.fail("wait for pipe but failed: elapsed " + watch.elapsed(TimeUnit.SECONDS));
            }
            if (pipe.getState() == Pipe.State.ERROR) {
                Assertions.fail("pipe in ERROR state: " + pipe);
            }
            pipe.getFileRunner().schedule();
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Assertions.fail("wait for pipe but failed: " + e);
            }
        }
    }

    @Test
    public void testPipeWithWarehouse() throws Exception {
        // not exists
        String sql = "create pipe p_warehouse properties('warehouse' = 'w1') " +
                "as insert into tbl select * from files('path'='fake://pipe', 'format'='parquet')";
        Exception e = Assertions.assertThrows(ErrorReportException.class, () -> createPipe(sql));
        Assertions.assertEquals("Warehouse name: w1 not exist.", e.getMessage());

        // mock the warehouse
        new MockUp<WarehouseManager>() {
            @Mock
            public Warehouse getWarehouse(String warehouseName) {
                return new DefaultWarehouse(1000L, "w1");
            }
        };

        createPipe(sql);
        Pipe pipe = getPipe("p_warehouse");
        Assertions.assertTrue(pipe.getTaskProperties().containsKey(PropertyAnalyzer.PROPERTIES_WAREHOUSE),
                pipe.getTaskProperties().toString());
        Assertions.assertEquals("('warehouse'='w1')", pipe.getPropertiesString());

        // alter pipe
        alterPipe("alter pipe p_warehouse set('warehouse' = 'w2') ");
        Assertions.assertEquals("w2", pipe.getTaskProperties().get(PropertyAnalyzer.PROPERTIES_WAREHOUSE),
                pipe.getTaskProperties().toString());
    }

    @Test
    public void persistPipe() throws Exception {
        PipeManager pm = ctx.getGlobalStateMgr().getPipeManager();
        pm.clear();

        UtFrameUtils.PseudoJournalReplayer.resetFollowerJournalQueue();
        new UtFrameUtils.PseudoImage();
        long dbId = ctx.getGlobalStateMgr().getLocalMetastore().getDb(PIPE_TEST_DB).getId();
        pm.dropPipesOfDb(PIPE_TEST_DB, dbId);

        // create pipe 1
        String sql = "create pipe p1 properties ('AUTO_INGEST'='FALSE') as " +
                "insert into tbl select * from files('path'='fake://pipe', 'format'='parquet')";
        CreatePipeStmt createStmt = (CreatePipeStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        pm.createPipe(ctx, createStmt);
        UtFrameUtils.PseudoImage image1 = new UtFrameUtils.PseudoImage();
        pm.getRepo().save(image1.getImageWriter());

        // restore from image
        PipeManager pm1 = new PipeManager();
        SRMetaBlockReader reader = new SRMetaBlockReaderV2(image1.getJsonReader());
        pm1.getRepo().load(reader);
        reader.close();
        Assertions.assertEquals(pm.getPipesUnlock(), pm1.getPipesUnlock());

        // create pipe 2
        // pause pipe 1
        sql = "create pipe p2 as insert into tbl select * from files('path'='fake://pipe', 'format'='parquet')";
        CreatePipeStmt createStmt1 = (CreatePipeStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        pm.createPipe(ctx, createStmt1);
        sql = "alter pipe p1 suspend";
        AlterPipeStmt alterPipeStmt = (AlterPipeStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        pm.alterPipe(alterPipeStmt);
        UtFrameUtils.PseudoImage image2 = new UtFrameUtils.PseudoImage();
        pm.getRepo().save(image2.getImageWriter());

        // restore and check
        PipeManager pm2 = new PipeManager();
        reader = new SRMetaBlockReaderV2(image2.getJsonReader());
        pm2.getRepo().load(reader);
        reader.close();
        Assertions.assertEquals(pm.getPipesUnlock(), pm2.getPipesUnlock());
        Pipe p1 = pm2.mayGetPipe(new PipeName(PIPE_TEST_DB, "p1")).get();
        Assertions.assertEquals(Pipe.State.SUSPEND, p1.getState());

        // replay journal at follower
        PipeManager follower = new PipeManager();
        PipeOpEntry opEntry = (PipeOpEntry) UtFrameUtils.PseudoJournalReplayer.replayNextJournal(OperationType.OP_PIPE);
        follower.getRepo().replay(opEntry);
        Assertions.assertEquals(pm1.getPipesUnlock(), follower.getPipesUnlock());
        opEntry = (PipeOpEntry) UtFrameUtils.PseudoJournalReplayer.replayNextJournal(OperationType.OP_PIPE);
        follower.getRepo().replay(opEntry);
        AlterPipeLog alterLog = (AlterPipeLog) UtFrameUtils.PseudoJournalReplayer.replayNextJournal(OperationType.OP_ALTER_PIPE);
        follower.getRepo().replayAlterPipe(alterLog);
        Assertions.assertEquals(pm2.getPipesUnlock(), follower.getPipesUnlock());

        // Validate pipe execution
        Pipe p2 = follower.mayGetPipe(new PipeName(PIPE_TEST_DB, "p2")).get();
        p2.getFileRunner().poll();
        p1 = follower.mayGetPipe(new PipeName(PIPE_TEST_DB, "p1")).get();
        Assertions.assertEquals(Pipe.State.SUSPEND, p1.getState());
    }

    private void mockTaskLongRunning(long runningSecs, Constants.TaskRunState result) {
        new MockUp<TaskRunExecutor>() {
            /**
             * @see TaskRunExecutor#executeTaskRun(TaskRun)
             */
            @Mock
            public boolean executeTaskRun(TaskRun taskRun) {

                ScheduledExecutorService executorService = Executors.newSingleThreadScheduledExecutor();
                executorService.schedule(() -> {
                    // Like the real executor: the task run scheduler archives a done run only in a finish state.
                    taskRun.getStatus().setState(result);
                    taskRun.getFuture().complete(result);
                }, runningSecs, TimeUnit.SECONDS);
                return true;
            }
        };
    }

    private void mockTaskExecutor(Supplier<Constants.TaskRunState> runnable) {

        new MockUp<TaskRunExecutor>() {
            /**
             * @see TaskRunExecutor#executeTaskRun(TaskRun)
             */
            @Mock
            public boolean executeTaskRun(TaskRun taskRun) {
                // Like the real executor: the task run scheduler archives a done run only in a finish state.
                try {
                    Constants.TaskRunState result = runnable.get();
                    taskRun.getStatus().setState(result);
                    taskRun.getFuture().complete(result);
                } catch (Exception e) {
                    taskRun.getStatus().setState(Constants.TaskRunState.FAILED);
                    taskRun.getFuture().completeExceptionally(e);
                }
                return true;
            }
        };
    }

    private void mockTaskExecution(Constants.TaskRunState executionState) {
        new MockUp<TaskManager>() {
            @Mock
            public SubmitResult executeTaskAsync(Task task, ExecuteOption option) {
                CompletableFuture<Constants.TaskRunState> future = new CompletableFuture<>();
                future.complete(executionState);
                return new SubmitResult("queryid", SubmitResult.SubmitStatus.SUBMITTED, future);
            }
        };
    }

    /**
     * Stubs {@link TaskManager#executeTaskAsync} for the duration of the current test.
     *
     * <p>Deliberately a {@link MockUp} rather than {@code new Expectations(taskManager)}: the dynamic
     * partial-mocking form records every call made on the live TaskManager singleton while its recording
     * block is open, and that singleton's own dispatch scheduler calls
     * {@code TaskManager#rescheduleDispatchIfIntervalChanged()} from a background thread once per
     * {@code task_runs_dispatch_interval_ms}. A tick that lands inside the recording window is recorded as
     * an expectation nothing ever replays, and the test then fails at teardown with "Missing 1 invocation
     * to ... rescheduleDispatchIfIntervalChanged()". A MockUp redefines only the one method, so unrelated
     * background traffic on the singleton stays invisible to it.</p>
     */
    private void mockTaskSubmission(Supplier<SubmitResult> submission) {
        new MockUp<TaskManager>() {
            @Mock
            public SubmitResult executeTaskAsync(Task task, ExecuteOption option) {
                return submission.get();
            }
        };
    }

    /** An accepted submission whose task run has already finished as FAILED. */
    private static SubmitResult submittedWithFailedRun() {
        SubmitResult submit = new SubmitResult("queryid", SubmitResult.SubmitStatus.SUBMITTED);
        FutureTask<Constants.TaskRunState> future = new FutureTask<>(() -> Constants.TaskRunState.FAILED);
        submit.setFuture(future);
        future.run();
        return submit;
    }

    /** An accepted submission whose task run has been cancelled. */
    private static SubmitResult submittedWithCancelledRun() {
        SubmitResult submit = new SubmitResult("queryid", SubmitResult.SubmitStatus.SUBMITTED);
        FutureTask<Constants.TaskRunState> future = new FutureTask<>(() -> Constants.TaskRunState.FAILED);
        submit.setFuture(future);
        future.cancel(true);
        return submit;
    }

    /** An accepted submission whose task run has already finished as SUCCESS. */
    private static SubmitResult submittedWithSucceededRun() {
        SubmitResult submit = new SubmitResult("queryid", SubmitResult.SubmitStatus.SUBMITTED);
        FutureTask<Constants.TaskRunState> future = new FutureTask<>(() -> Constants.TaskRunState.SUCCESS);
        submit.setFuture(future);
        future.run();
        return submit;
    }

    /**
     * Makes every listing of the pipe source return one new file, so a continuous pipe gets a new
     * batch each time it polls with nothing left to load.
     */
    private void mockNewFileOnEachPoll() {
        new MockUp<HdfsUtil>() {
            private int seq = 0;

            @Mock
            public List<FileStatus> listFileMeta(String path, Map<String, String> properties, boolean skipDir) {
                seq++;
                return Lists.newArrayList(new FileStatus(1024, false, 1, 1024, seq, new Path("file-" + seq)));
            }
        };
    }

    /**
     * Runs the pipe's single task through {@code attempts} failed attempts in a row. Expects the task
     * to be RUNNABLE, or not built yet, and leaves it in ERROR after the last attempt.
     */
    private static void failCurrentTask(Pipe pipe, int attempts) {
        for (int i = 0; i < attempts; i++) {
            if (i > 0) {
                pipe.getFileRunner().schedule(); // clear the error -> RUNNABLE
            }
            pipe.getFileRunner().schedule(); // submit -> RUNNING
            pipe.getFileRunner().schedule(); // execution failed -> ERROR
        }
    }

    private void mockPollError(int errorCount) {
        // poll error
        new MockUp<HdfsUtil>() {
            private int count = 0;

            @Mock
            public List<FileStatus> listFileMeta(String path, BrokerDesc brokerDesc) throws StarRocksException {
                count++;
                if (count <= errorCount) {
                    throw new StarRocksException("network connection error");
                } else {
                    List<FileStatus> res = new ArrayList<>();
                    res.add(new FileStatus(1024, false, 1, 1, 1, new Path("file1")));
                    return res;
                }
            }
        };
    }

    public static void mockRepoExecutorDML() {
        new MockUp<SimpleExecutor>() {
            @Mock
            public void executeDML(String sql) {
            }

            @Mock
            public List<TResultBatch> executeDQL(String sql) {
                return Lists.newArrayList();
            }

            @Mock
            public void executeDDL(String sql) {
            }
        };
    }

    private void mockRepoExecutor() {
        new MockUp<SimpleExecutor>() {
            @Mock
            public void executeDML(String sql) {
            }

            @Mock
            public List<TResultBatch> executeDQL(String sql) {
                return Lists.newArrayList();
            }

            @Mock
            public void executeDDL(String sql) {
            }
        };

        new MockUp<FileListTableRepo>() {
            private List<PipeFileRecord> records = new ArrayList<>();

            @Mock
            public void updateFileState(List<PipeFileRecord> files, FileListRepo.PipeFileState state, String label) {
                for (PipeFileRecord file : files) {
                    PipeFileRecord record = records.stream().filter(x -> x.equals(file)).findFirst().get();
                    record.loadState = state;
                    record.insertLabel = label;
                }
            }

            @Mock
            public List<PipeFileRecord> listFilesByState(FileListRepo.PipeFileState state, long limit) {
                return records.stream().filter(x -> x.getLoadState().equals(state)).collect(Collectors.toList());
            }

            @Mock
            public PipeFileRecord listFilesByPath(String path) {
                return records.stream().filter(x -> x.getFileName().equals(path)).findFirst().orElse(null);
            }

            @Mock
            public void stageFiles(List<PipeFileRecord> records) {
                this.records.addAll(records);
            }

        };
    }

    @Test
    public void pollPipe() throws Exception {
        final String pipeName = "p3";
        String sql = "create pipe p3 properties('poll_interval' = '1') as " +
                "insert into tbl1 select * from files('path'='fake://pipe', 'format'='parquet')";
        createPipe(sql);

        Pipe p3 = getPipe(pipeName);
        Assertions.assertEquals(0, p3.getFileRunner().getLastPolledTime());
        p3.getFileRunner().poll();

        Thread.sleep(1000);
        p3.getFileRunner().poll();
        long timePoint = System.currentTimeMillis() / 1000;
        long diff = timePoint - p3.getFileRunner().getLastPolledTime();
        Assertions.assertTrue(diff >= 0 && diff <= 10, "Time diff: " + diff + " should less than 10 seconds");

        p3.getFileRunner().poll();
        diff = p3.getFileRunner().getLastPolledTime() - timePoint;
        Assertions.assertTrue(diff >= 0 && diff <= 10, "Time diff: " + diff + " should less than 10 seconds");
    }

    @Test
    public void executePipe() throws Exception {
        mockRepoExecutor();
        String sql = "create pipe p3 as insert into tbl1 select * from files('path'='fake://pipe', 'format'='parquet')";
        CreatePipeStmt createStmt = (CreatePipeStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        PipeManager pm = ctx.getGlobalStateMgr().getPipeManager();
        pm.createPipe(ctx, createStmt);

        mockTaskExecution(Constants.TaskRunState.SUCCESS);
        Pipe p1 = pm.mayGetPipe(new PipeName(PIPE_TEST_DB, "p3")).get();
        p1.getFileRunner().poll();
        p1.getFileRunner().schedule();
        p1.getFileRunner().schedule();
        FilePipeSource source = (FilePipeSource) p1.getPipeSource();

        FileListRepo repo = source.getFileListRepo();
        Assertions.assertEquals(1, repo.listFilesByState(FileListRepo.PipeFileState.FINISHED, 0).size());
    }

    @Test
    @Disabled("flaky test")
    public void testExecuteTaskSubmitFailed() throws Exception {
        mockRepoExecutor();
        final String pipeName = "p3";
        String sql = "create pipe p3 as insert into tbl1 select * from files('path'='fake://pipe', 'format'='parquet')";
        createPipe(sql);

        // poll error
        mockPollError(1);

        Pipe p3 = getPipe(pipeName);
        p3.getFileRunner().poll();
        Assertions.assertEquals(Pipe.State.ERROR, p3.getState());

        // clear the error and resume the pipe
        resumePipe(pipeName);
        p3.getFileRunner().setLastPolledTime(0);
        Assertions.assertEquals(Pipe.State.RUNNING, p3.getState());
        p3.getFileRunner().poll();
        p3.getFileRunner().schedule();
        Assertions.assertEquals(Pipe.State.RUNNING, p3.getState());
        Assertions.assertEquals(1, p3.getFileRunner().getRunningTasks().size());

        // submit error
        mockTaskSubmission(() -> new SubmitResult("queryid", SubmitResult.SubmitStatus.FAILED));

        Thread.sleep(1000);
        Assertions.assertEquals(1, p3.getFileRunner().getRunningTasks().size());
        // retry several times, until failed
        for (int i = 0; i < Pipe.FAILED_TASK_THRESHOLD; i++) {
            p3.getFileRunner().schedule();
            Assertions.assertEquals(Pipe.State.RUNNING, p3.getState());
            Assertions.assertEquals(1, p3.getFileRunner().getRunningTasks().size());
            Assertions.assertTrue(p3.getFileRunner().getRunningTasks().stream().allMatch(PipeTaskDesc::isError),
                    String.format("iteration %d: %s", i, p3.getFileRunner().getRunningTasks()));

            p3.getFileRunner().schedule();
            Assertions.assertEquals(Pipe.State.RUNNING, p3.getState());
            Assertions.assertTrue(p3.getFileRunner().getRunningTasks().stream().allMatch(PipeTaskDesc::isRunnable),
                    String.format("iteration %d: %s", i, p3.getFileRunner().getRunningTasks()));
        }
        p3.getFileRunner().schedule();
        Assertions.assertEquals(Pipe.FAILED_TASK_THRESHOLD + 1, p3.getFileRunner().getFailedTaskExecutionCount());
        Assertions.assertEquals(Pipe.State.ERROR, p3.getState());

        // retry all
        {
            AlterPipeStmt alter = (AlterPipeStmt) UtFrameUtils.parseStmtWithNewParser("alter pipe p3 retry all", ctx);
            p3.getFileRunner().retry((AlterPipeClauseRetry) alter.getAlterPipeClause());
            List<PipeFileRecord> unloadedFiles =
                    p3.getPipeSource().getFileListRepo().listFilesByState(FileListRepo.PipeFileState.UNLOADED, 0);
            Assertions.assertEquals(1, unloadedFiles.size());
        }
    }

    private void pipeRetryFailedTask(Pipe p3, boolean retryAll) throws Exception {
        // retry several times, until failed
        for (int i = 0; i < Pipe.FAILED_TASK_THRESHOLD; i++) {
            // submit task, turn into running
            p3.getFileRunner().schedule();
            Assertions.assertEquals(Pipe.State.RUNNING, p3.getState(), String.format("iteration %d", i));
            Assertions.assertTrue(p3.getFileRunner().getRunningTasks().stream().allMatch(PipeTaskDesc::isRunning),
                    String.format("iteration %d: %s", i, p3.getFileRunner().getRunningTasks()));

            // task execution failed, turn into error
            p3.getFileRunner().schedule();
            Assertions.assertEquals(Pipe.State.RUNNING, p3.getState(), String.format("iteration %d", i));
            Assertions.assertTrue(p3.getFileRunner().getRunningTasks().stream().allMatch(PipeTaskDesc::isError),
                    String.format("iteration %d: %s", i, p3.getFileRunner().getRunningTasks()));

            // cleanup error state, and turn into runnable
            p3.getFileRunner().schedule();
            Assertions.assertEquals(Pipe.State.RUNNING, p3.getState(), String.format("iteration %d", i));
            Assertions.assertTrue(p3.getFileRunner().getRunningTasks().stream().allMatch(PipeTaskDesc::isRunnable),
                    String.format("iteration %d: %s", i, p3.getFileRunner().getRunningTasks()));
        }
        p3.getFileRunner().schedule();
        p3.getFileRunner().schedule();
        Assertions.assertEquals(Pipe.FAILED_TASK_THRESHOLD + 1, p3.getFileRunner().getFailedTaskExecutionCount());
        Assertions.assertEquals(Pipe.State.ERROR, p3.getState());

        // retry all
        if (retryAll) {
            String sql = String.format("alter pipe %s retry all", p3.getName());
            AlterPipeStmt alter = (AlterPipeStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
            p3.getFileRunner().retry((AlterPipeClauseRetry) alter.getAlterPipeClause());
            List<PipeFileRecord> unloadedFiles =
                    p3.getPipeSource().getFileListRepo().listFilesByState(FileListRepo.PipeFileState.UNLOADED, 0);
            Assertions.assertEquals(1, unloadedFiles.size());
            Assertions.assertEquals(Pipe.State.RUNNING, p3.getState());
        } else {
            List<PipeFileRecord> errorFiles =
                    p3.getPipeSource().getFileListRepo().listFilesByState(FileListRepo.PipeFileState.ERROR, 0);
            for (PipeFileRecord file : errorFiles) {
                String sql =
                        String.format("alter pipe %s retry file %s", p3.getName(), Strings.quote(file.getFileName()));
                AlterPipeStmt alter = (AlterPipeStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
                p3.getFileRunner().retry((AlterPipeClauseRetry) alter.getAlterPipeClause());
            }
            Assertions.assertEquals(Pipe.State.RUNNING, p3.getState());
            List<PipeFileRecord> unloadedFiles =
                    p3.getPipeSource().getFileListRepo().listFilesByState(FileListRepo.PipeFileState.UNLOADED, 0);
            Assertions.assertEquals(1, unloadedFiles.size());
        }

        // RETRY restarts the pipe with a clean failure count, as RESUME does.
        Assertions.assertEquals(0, p3.getFileRunner().getFailedTaskExecutionCount());
    }

    private Pipe preparePipe(String pipeName) throws Exception {
        String sql = String.format("create pipe %s as insert into tbl1 " +
                "select * from files('path'='fake://pipe', 'format'='parquet')", pipeName);
        createPipe(sql);

        // poll the pipe to generate tasks
        Pipe p3 = getPipe(pipeName);
        p3.getFileRunner().poll();
        p3.getFileRunner().setLastPolledTime(0);
        Assertions.assertEquals(Pipe.State.RUNNING, p3.getState());
        return p3;
    }

    @Test
    public void testExecuteFailed() throws Exception {
        mockRepoExecutor();

        // One stub for the whole test; the flag below picks the outcome of the next submission.
        AtomicBoolean cancelled = new AtomicBoolean(false);
        mockTaskSubmission(() -> cancelled.get() ? submittedWithCancelledRun() : submittedWithFailedRun());

        // mock execution failed
        for (boolean retryAll : Lists.newArrayList(true, false)) {
            final String pipeName = "p3";
            Pipe p3 = preparePipe(pipeName);
            Assertions.assertEquals(0, p3.getFileRunner().getRunningTasks().size());
            pipeRetryFailedTask(p3, retryAll);
            dropPipe(pipeName);
        }

        // mock execution cancelled
        cancelled.set(true);
        for (boolean retryAll : Lists.newArrayList(true, false)) {
            final String pipeName = "p4";
            Pipe p4 = preparePipe(pipeName);
            Assertions.assertEquals(0, p4.getFileRunner().getRunningTasks().size());
            pipeRetryFailedTask(p4, retryAll);
            dropPipe(pipeName);
        }
    }

    // Whether TaskManager still has a task of the pipe, named as PipeTaskDesc.genUniqueTaskName() names them.
    private static boolean hasPipeTasks(String pipeName) {
        return GlobalStateMgr.getCurrentState().getTaskManager().filterTasks(null).stream()
                .anyMatch(task -> task.getName().startsWith("pipe-" + pipeName + "-task-"));
    }

    /**
     * Pipe tasks carry no expire time, so the pipe drops the task of a batch once the batch is done. Otherwise every
     * batch would stay in TaskManager, and in information_schema.tasks, for good.
     */
    @Test
    public void testFinishedTaskIsDropped() throws Exception {
        mockRepoExecutor();
        mockTaskExecution(Constants.TaskRunState.SUCCESS);
        final String pipeName = "p_drop_finished";
        Pipe pipe = preparePipe(pipeName);
        TaskManager taskManager = GlobalStateMgr.getCurrentState().getTaskManager();

        pipe.getFileRunner().schedule(); // build the task and submit it
        Assertions.assertEquals(1, pipe.getFileRunner().getRunningTasks().size());
        String taskName = pipe.getFileRunner().getRunningTasks().get(0).getUniqueTaskName();
        Assertions.assertTrue(taskManager.containTask(taskName));

        pipe.getFileRunner().schedule(); // the run succeeded: finalize the batch
        Assertions.assertTrue(pipe.getFileRunner().getRunningTasks().isEmpty());
        Assertions.assertEquals(1,
                pipe.getPipeSource().getFileListRepo().listFilesByState(FileListRepo.PipeFileState.FINISHED, 0).size());
        Assertions.assertFalse(taskManager.containTask(taskName));
        Assertions.assertFalse(hasPipeTasks(pipeName));

        dropPipe(pipeName);
    }

    /**
     * Each retry of a failed batch runs as a new task, so the task of every failed attempt is dropped as well, not only
     * the last one.
     */
    @Test
    public void testFailedAttemptTasksAreDropped() throws Exception {
        mockRepoExecutor();
        final String pipeName = "p_drop_failed";
        Pipe pipe = preparePipe(pipeName);
        mockTaskSubmission(PipeManagerTest::submittedWithFailedRun);
        TaskManager taskManager = GlobalStateMgr.getCurrentState().getTaskManager();

        List<String> attemptTaskNames = new ArrayList<>();
        for (int i = 0; i <= Pipe.FAILED_TASK_THRESHOLD; i++) {
            pipe.getFileRunner().schedule(); // submit -> RUNNING
            String taskName = pipe.getFileRunner().getRunningTasks().get(0).getUniqueTaskName();
            Assertions.assertTrue(taskManager.containTask(taskName), "attempt " + i);
            attemptTaskNames.add(taskName);

            pipe.getFileRunner().schedule(); // execution failed -> ERROR, which ends the attempt
            Assertions.assertFalse(taskManager.containTask(taskName), "attempt " + i);

            if (i < Pipe.FAILED_TASK_THRESHOLD) {
                pipe.getFileRunner().schedule(); // retry as a new task -> RUNNABLE
            }
        }
        Assertions.assertEquals(Pipe.State.ERROR, pipe.getState());
        Assertions.assertTrue(pipe.getFileRunner().getRunningTasks().isEmpty());
        Assertions.assertEquals(Pipe.FAILED_TASK_THRESHOLD + 1, attemptTaskNames.stream().distinct().count());
        Assertions.assertFalse(hasPipeTasks(pipeName));

        dropPipe(pipeName);
    }

    /**
     * A done future does not end an attempt yet: the task run scheduler archives the run on its next dispatch round.
     * Until then the attempt stays running and keeps its task, so that the drop is journaled after the run's archive
     * record.
     */
    @Test
    public void testAttemptEndsAfterTaskRunIsArchived() throws Exception {
        mockRepoExecutor();
        final String pipeName = "p_wait_archive";
        Pipe pipe = preparePipe(pipeName);
        TaskManager taskManager = GlobalStateMgr.getCurrentState().getTaskManager();
        TaskRunScheduler taskRunScheduler = taskManager.getTaskRunScheduler();

        // Hand the pipe a done future, but leave the task's run registered as running, as the scheduler does until its
        // next dispatch round. The run's own future stays open, so the scheduler of this FE does not archive it.
        List<TaskRun> registeredRuns = new ArrayList<>();
        new MockUp<TaskManager>() {
            @Mock
            public SubmitResult executeTaskAsync(Task task, ExecuteOption option) {
                TaskRun run = TaskRunBuilder.newBuilder(task).build();
                run.initStatus("queryid", System.currentTimeMillis());
                taskRunScheduler.addRunningTaskRun(run);
                registeredRuns.add(run);
                CompletableFuture<Constants.TaskRunState> future = new CompletableFuture<>();
                future.complete(Constants.TaskRunState.SUCCESS);
                return new SubmitResult("queryid", SubmitResult.SubmitStatus.SUBMITTED, future);
            }
        };

        try {
            pipe.getFileRunner().schedule(); // build the task and submit it
            Assertions.assertEquals(1, registeredRuns.size());
            String taskName = pipe.getFileRunner().getRunningTasks().get(0).getUniqueTaskName();

            pipe.getFileRunner().schedule();
            pipe.getFileRunner().schedule();
            Assertions.assertEquals(1, pipe.getFileRunner().getRunningTasks().size());
            Assertions.assertTrue(pipe.getFileRunner().getRunningTasks().get(0).isRunning());
            Assertions.assertTrue(taskManager.containTask(taskName));

            // the scheduler archives the run
            taskRunScheduler.removeRunningTask(registeredRuns.get(0).getTaskId());
            pipe.getFileRunner().schedule();
            Assertions.assertTrue(pipe.getFileRunner().getRunningTasks().isEmpty());
            Assertions.assertFalse(taskManager.containTask(taskName));
        } finally {
            registeredRuns.forEach(run -> taskRunScheduler.removeRunningTask(run.getTaskId()));
        }

        dropPipe(pipeName);
    }

    /**
     * The scheduler archives a run under the task run lock, and removes it from the running map before it adds it to
     * the history. A pipe that looks in between must not end the attempt yet: the failed run is not in the history, so
     * its LabelAlreadyUsed error, which means an earlier attempt already loaded the batch, would read as an unknown
     * failure.
     */
    @Test
    public void testFailedAttemptWaitsForArchiveUnderTaskRunLock() throws Exception {
        mockRepoExecutor();
        final String pipeName = "p_archive_lock";
        Pipe pipe = preparePipe(pipeName);
        TaskManager taskManager = GlobalStateMgr.getCurrentState().getTaskManager();
        TaskRunManager taskRunManager = taskManager.getTaskRunManager();

        // The run fails and is never left in the running map: the archive has already removed it from there.
        List<TaskRun> submittedRuns = new ArrayList<>();
        new MockUp<TaskManager>() {
            @Mock
            public SubmitResult executeTaskAsync(Task task, ExecuteOption option) {
                TaskRun run = TaskRunBuilder.newBuilder(task).build();
                run.initStatus("queryid-" + task.getId(), System.currentTimeMillis());
                submittedRuns.add(run);
                CompletableFuture<Constants.TaskRunState> future = new CompletableFuture<>();
                future.complete(Constants.TaskRunState.FAILED);
                return new SubmitResult(run.getStatus().getQueryId(), SubmitResult.SubmitStatus.SUBMITTED, future);
            }
        };
        // ...but has not added it to the history yet, and holds the task run lock until it has.
        AtomicBoolean archiving = new AtomicBoolean(true);
        new MockUp<TaskRunManager>() {
            @Mock
            public boolean tryTaskRunLock(Invocation invocation) {
                return !archiving.get() && invocation.<Boolean>proceed();
            }
        };

        pipe.getFileRunner().schedule(); // build the task and submit it
        pipe.getFileRunner().schedule();
        Assertions.assertEquals(1, pipe.getFileRunner().getRunningTasks().size());
        Assertions.assertTrue(pipe.getFileRunner().getRunningTasks().get(0).isRunning(),
                pipe.getFileRunner().getRunningTasks().toString());

        // The archive completes.
        TaskRunStatus status = submittedRuns.get(0).getStatus();
        status.setState(Constants.TaskRunState.FAILED);
        status.setErrorMessage(new LabelAlreadyUsedException(
                pipe.getFileRunner().getRunningTasks().get(0).getUniqueTaskName()).getMessage());
        taskRunManager.getTaskRunHistory().addHistory(status);
        archiving.set(false);

        pipe.getFileRunner().schedule();
        Assertions.assertTrue(pipe.getFileRunner().getRunningTasks().isEmpty());
        Assertions.assertEquals(1,
                pipe.getPipeSource().getFileListRepo().listFilesByState(FileListRepo.PipeFileState.FINISHED, 0).size());
        Assertions.assertEquals(0,
                pipe.getPipeSource().getFileListRepo().listFilesByState(FileListRepo.PipeFileState.ERROR, 0).size());

        dropPipe(pipeName);
    }

    /**
     * A continuous pipe whose batches each fail once and then load on the retry keeps running. The
     * pipe stops only when task executions fail many times in a row, and a task that loads ends the
     * streak, so short object-store stalls hours apart do not add up to stopping the pipe (POST-2003).
     */
    @Test
    public void testTransientTaskFailuresDoNotStopPipe() throws Exception {
        mockRepoExecutor();
        mockNewFileOnEachPoll();
        // Every batch fails its first attempt and loads on the retry.
        AtomicInteger submissions = new AtomicInteger();
        mockTaskSubmission(() -> submissions.getAndIncrement() % 2 == 0
                ? submittedWithFailedRun() : submittedWithSucceededRun());

        final String pipeName = "p_transient_failures";
        Pipe pipe = preparePipe(pipeName);

        int batches = 3 * (Pipe.FAILED_TASK_THRESHOLD + 1);
        for (int batch = 0; batch < batches; batch++) {
            pipe.getFileRunner().setLastPolledTime(0);
            pipe.getFileRunner().poll(); // stage the next file once the previous batch has loaded
            failCurrentTask(pipe, 1);
            Assertions.assertEquals(Pipe.State.RUNNING, pipe.getState(), "batch " + batch);

            pipe.getFileRunner().schedule(); // clear the error -> RUNNABLE
            pipe.getFileRunner().schedule(); // resubmit -> RUNNING
            pipe.getFileRunner().schedule(); // the retry loaded -> FINISHED, task removed
            Assertions.assertEquals(Pipe.State.RUNNING, pipe.getState(), "batch " + batch);
            Assertions.assertTrue(pipe.getFileRunner().getRunningTasks().isEmpty(),
                    "batch " + batch + ": " + pipe.getFileRunner().getRunningTasks());
        }
        Assertions.assertEquals(0, pipe.getFileRunner().getFailedTaskExecutionCount());
        Assertions.assertEquals(batches, pipe.getPipeSource().getFileListRepo()
                .listFilesByState(FileListRepo.PipeFileState.FINISHED, 0).size());

        dropPipe(pipeName);
    }

    /**
     * RETRY on a pipe stopped by too many failures restarts it with a clean failure count, as RESUME
     * does. With the old count, still over the limit, the next single failure stopped it again.
     */
    @Test
    public void testRetryAfterErrorStartsNewFailureStreak() throws Exception {
        mockRepoExecutor();
        mockTaskSubmission(PipeManagerTest::submittedWithFailedRun);

        final String pipeName = "p_retry_after_error";
        Pipe pipe = preparePipe(pipeName);
        failCurrentTask(pipe, Pipe.FAILED_TASK_THRESHOLD + 1);
        Assertions.assertEquals(Pipe.State.ERROR, pipe.getState());

        alterPipe("alter pipe " + pipeName + " retry all");
        Assertions.assertEquals(Pipe.State.RUNNING, pipe.getState());
        Assertions.assertEquals(0, pipe.getFileRunner().getFailedTaskExecutionCount());

        failCurrentTask(pipe, 1);
        Assertions.assertEquals(Pipe.State.RUNNING, pipe.getState());
        Assertions.assertEquals(1, pipe.getFileRunner().getFailedTaskExecutionCount());

        dropPipe(pipeName);
    }

    /**
     * The pipe-level limit is pipe_max_consecutive_failed_task_executions, separate from the per-task
     * retry limit. Raised above it, a batch that keeps failing is given up on, its files are left in
     * ERROR for ALTER PIPE RETRY, and the pipe moves on. Lowered below it, the pipe stops before the
     * task has used up its retries.
     */
    @Test
    public void testConsecutiveFailureLimitIsConfigurable() throws Exception {
        mockRepoExecutor();
        mockNewFileOnEachPoll();
        AtomicBoolean fail = new AtomicBoolean(true);
        mockTaskSubmission(() -> fail.get() ? submittedWithFailedRun() : submittedWithSucceededRun());

        int defaultLimit = Config.pipe_max_consecutive_failed_task_executions;
        try {
            Config.pipe_max_consecutive_failed_task_executions = 100;
            Pipe raised = preparePipe("p_limit_raised");
            failCurrentTask(raised, Pipe.FAILED_TASK_THRESHOLD + 1);
            Assertions.assertEquals(Pipe.State.RUNNING, raised.getState());
            Assertions.assertTrue(raised.getFileRunner().getRunningTasks().isEmpty(),
                    raised.getFileRunner().getRunningTasks().toString());
            Assertions.assertEquals(1, raised.getPipeSource().getFileListRepo()
                    .listFilesByState(FileListRepo.PipeFileState.ERROR, 0).size());
            Assertions.assertEquals(Pipe.FAILED_TASK_THRESHOLD + 1, raised.getFileRunner().getFailedTaskExecutionCount());

            // The next batch loads and ends the streak.
            fail.set(false);
            raised.getFileRunner().setLastPolledTime(0);
            raised.getFileRunner().poll();
            raised.getFileRunner().schedule(); // build the task and submit it -> RUNNING
            raised.getFileRunner().schedule(); // loaded -> FINISHED
            Assertions.assertEquals(Pipe.State.RUNNING, raised.getState());
            Assertions.assertEquals(0, raised.getFileRunner().getFailedTaskExecutionCount());
            dropPipe("p_limit_raised");

            fail.set(true);
            Config.pipe_max_consecutive_failed_task_executions = 1;
            Pipe lowered = preparePipe("p_limit_lowered");
            failCurrentTask(lowered, 2);
            Assertions.assertEquals(Pipe.State.ERROR, lowered.getState());
            Assertions.assertEquals(2, lowered.getFileRunner().getFailedTaskExecutionCount());
            Assertions.assertEquals(1, lowered.getFileRunner().getRunningTasks().size(), "the task still has retries left");
            dropPipe("p_limit_lowered");
        } finally {
            Config.pipe_max_consecutive_failed_task_executions = defaultLimit;
        }
    }

    /**
     * The ERROR state a pipe enters after too many failed task executions goes to the edit log.
     * Kept only in the leader's memory, it was lost on FE restart or leader change, which brought the
     * pipe back as RUNNING, and followers replaying the journal never saw it.
     */
    @Test
    public void testTooManyFailuresErrorStateIsPersisted() throws Exception {
        mockRepoExecutor();
        mockTaskSubmission(PipeManagerTest::submittedWithFailedRun);

        final String pipeName = "p_error_persisted";
        Pipe pipe = preparePipe(pipeName);

        // A follower that holds the pipe as RUNNING and follows the leader's journal from here on.
        PipeManager pm = ctx.getGlobalStateMgr().getPipeManager();
        UtFrameUtils.PseudoJournalReplayer.resetFollowerJournalQueue();
        UtFrameUtils.PseudoImage image = new UtFrameUtils.PseudoImage();
        pm.getRepo().save(image.getImageWriter());
        PipeManager follower = new PipeManager();
        SRMetaBlockReader reader = new SRMetaBlockReaderV2(image.getJsonReader());
        follower.getRepo().load(reader);
        reader.close();
        Pipe followerPipe = follower.mayGetPipe(new PipeName(PIPE_TEST_DB, pipeName)).get();
        Assertions.assertEquals(Pipe.State.RUNNING, followerPipe.getState());

        failCurrentTask(pipe, Pipe.FAILED_TASK_THRESHOLD + 1);
        Assertions.assertEquals(Pipe.State.ERROR, pipe.getState());

        replayAlterPipeLogs(follower);
        Assertions.assertEquals(Pipe.State.ERROR, followerPipe.getState());

        dropPipe(pipeName);
    }

    /** Replays every queued ALTER PIPE journal entry into {@code follower}. */
    private static void replayAlterPipeLogs(PipeManager follower) throws Exception {
        while (true) {
            AlterPipeLog log;
            try {
                log = (AlterPipeLog) UtFrameUtils.PseudoJournalReplayer.replayNextJournal(OperationType.OP_ALTER_PIPE);
            } catch (Exception e) {
                if (StringUtils.contains(e.getMessage(), "queue is empty")) {
                    return;
                }
                throw e;
            }
            follower.getRepo().replayAlterPipe(log);
        }
    }

    @Test
    public void testTaskExecution() {
        PipeTaskDesc task = new PipeTaskDesc(1, "task", "test", "sql", null);

        // normal success
        {
            CompletableFuture<Constants.TaskRunState> future = new CompletableFuture<>();
            future.complete(Constants.TaskRunState.SUCCESS);
            task.setFuture(future);
            Assertions.assertFalse(task.isFinished());
            Assertions.assertFalse(task.isTaskRunning());
        }

        // exceptional
        {
            CompletableFuture<Constants.TaskRunState> future = new CompletableFuture<>();
            future.completeExceptionally(new RuntimeException("task failure"));
            task.setFuture(future);
            Assertions.assertFalse(task.isFinished());
            Assertions.assertFalse(task.isTaskRunning());
        }

        // running
        {
            CompletableFuture<Constants.TaskRunState> future = new CompletableFuture<>();
            task.setFuture(future);
            Assertions.assertFalse(task.isFinished());
            Assertions.assertTrue(task.isTaskRunning());
        }
    }

    @Test
    public void resumeAfterError() throws Exception {
        final String pipeName = "p3";
        String sql = "create pipe p3 as insert into tbl1 select * from files('path'='fake://pipe', 'format'='parquet')";
        createPipe(sql);

        mockPollError(1);
        Pipe p3 = getPipe(pipeName);
        // set error
        p3.setState(Pipe.State.ERROR);
        Assertions.assertEquals(Pipe.State.ERROR, p3.getState());

        // resume after error
        resumePipe(pipeName);
        Assertions.assertEquals(Pipe.State.RUNNING, p3.getState());
        Assertions.assertEquals(0, p3.getFileRunner().getFailedTaskExecutionCount());
    }

    /**
     * The suspend operation could either interrupt the normal execution of task, or
     */
    @Test
    public void testSuspend() throws Exception {
        mockRepoExecutor();
        final String name = "p_suspend";
        String sql = "create pipe p_suspend " +
                "properties('auto_ingest'='false') " +
                "as " +
                "insert into tbl1 select * from files('path'='fake://pipe', 'format'='parquet')";
        createPipe(sql);

        // normal execution of task, will retry after interruption
        mockTaskLongRunning(10, Constants.TaskRunState.SUCCESS);
        Pipe p = getPipe(name);
        p.getFileRunner().poll();
        p.getFileRunner().schedule();

        // suspend make the pipe-task enter RUNNABLE state
        suspendPipe(name);
        Assertions.assertEquals(1, p.getFileRunner().getRunningTasks().size());
        Assertions.assertEquals(PipeTaskDesc.PipeTaskState.RUNNABLE, p.getFileRunner().getRunningTasks().get(0).getState());

        // Throw the LabelAlreadyUsed exception
        // But Pipe could finish since this exception is acceptable
        mockTaskExecutor(() -> {
            throw new RuntimeException(new LabelAlreadyUsedException("h"));
        });
        resumePipe(name);
        waitPipeTaskFinish(name);

        dropPipe(name);
    }

    @Test
    public void executeAutoIngest() throws Exception {
        mockRepoExecutor();
        mockTaskExecution(Constants.TaskRunState.SUCCESS);
        // auto_ingest=false
        String pipeP3 = "p3";
        String p3Sql = "create pipe p3 properties('auto_ingest'='false') as " +
                "insert into tbl1 select * from files('path'='fake://pipe', 'format'='parquet')";
        createPipe(p3Sql);
        Pipe pipe = getPipe(pipeP3);
        Assertions.assertEquals(Pipe.State.RUNNING, pipe.getState());
        pipe.getFileRunner().poll();
        pipe.getFileRunner().schedule();
        pipe.getFileRunner().schedule();
        pipe.getFileRunner().poll();
        // schedule task
        pipe.getFileRunner().schedule();
        // finalize task
        pipe.getFileRunner().schedule();
        // trigger eos
        pipe.getFileRunner().schedule();
        Assertions.assertTrue(pipe.getPipeSource().eos());
        Assertions.assertEquals(Pipe.State.FINISHED, pipe.getState());

        // auto_ingest=true
        String pipeP4 = "p4";
        String p4Sql = "create pipe p4 properties('auto_ingest'='true') as " +
                "insert into tbl1 select * from files('path'='fake://pipe', 'format'='parquet')";
        createPipe(p4Sql);
        pipe = getPipe(pipeP4);
        Assertions.assertEquals(Pipe.State.RUNNING, pipe.getState());
        pipe.getFileRunner().poll();
        pipe.getFileRunner().schedule();
        pipe.getFileRunner().poll();
        pipe.getFileRunner().schedule();
        Assertions.assertFalse(pipe.getPipeSource().eos());
        Assertions.assertEquals(Pipe.State.RUNNING, pipe.getState());
    }

    private static final String CREATE_P_REPLACE_SQL =
            "create pipe p_replace as insert into tbl1 select * from files('path'='fake://pipe', 'format'='parquet')";
    private static final String REPLACE_P_REPLACE_SQL =
            "create or replace pipe p_replace as insert into tbl1 " +
                    "select * from files('path'='fake://pipe', 'format'='parquet')";

    @Test
    public void testReplaceChecksDropAtExecution() throws Exception {
        mockRepoExecutor();
        // the pipe appeared after the statement was authorized, and the user has no DROP on it
        createPipe(CREATE_P_REPLACE_SQL);
        long id = getPipe("p_replace").getId();
        new MockUp<Authorizer>() {
            @Mock
            public void checkPipeAction(ConnectContext context, PipeName name, PrivilegeType privilegeType)
                    throws AccessDeniedException {
                throw new AccessDeniedException();
            }
        };
        ErrorReportException e = Assertions.assertThrows(ErrorReportException.class,
                () -> createPipe(REPLACE_P_REPLACE_SQL));
        Assertions.assertTrue(e.getMessage().contains("DROP"), e.getMessage());
        Assertions.assertEquals(id, getPipe("p_replace").getId());
    }

    @Test
    public void testReplaceRejectsPipeReplacedAfterCheck() throws Exception {
        mockRepoExecutor();
        createPipe(CREATE_P_REPLACE_SQL);
        // DROP was checked on the old pipe, then another session replaces it before the write lock
        new MockUp<Authorizer>() {
            @Mock
            public void checkPipeAction(ConnectContext context, PipeName name, PrivilegeType privilegeType) {
                try {
                    dropPipe("p_replace");
                    createPipe(CREATE_P_REPLACE_SQL);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }
        };
        DdlException e = Assertions.assertThrows(DdlException.class, () -> createPipe(REPLACE_P_REPLACE_SQL));
        Assertions.assertTrue(e.getMessage().contains("changed concurrently"), e.getMessage());
        long id = getPipe("p_replace").getId();
        // a pipe that did not exist at the check but exists at the lock is not replaced either
        new MockUp<PipeManager>() {
            boolean hidden = false;

            @Mock
            public Optional<Pipe> mayGetPipe(Invocation inv, PipeName name) {
                if (!hidden) {
                    hidden = true;
                    return Optional.empty();
                }
                return inv.proceed();
            }
        };
        e = Assertions.assertThrows(DdlException.class, () -> createPipe(REPLACE_P_REPLACE_SQL));
        Assertions.assertTrue(e.getMessage().contains("changed concurrently"), e.getMessage());
        Assertions.assertEquals(id, getPipe("p_replace").getId());
    }

    @Test
    public void pipeCRUD() throws Exception {
        mockRepoExecutor();

        PipeManager pm = ctx.getGlobalStateMgr().getPipeManager();
        pm.clear();
        PipeName name = new PipeName(PIPE_TEST_DB, "p_crud");

        // create
        String sql =
                "create pipe p_crud as insert into tbl1 select * from files('path'='fake://pipe', 'format'='parquet')";
        CreatePipeStmt createStmt = (CreatePipeStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        pm.createPipe(ctx, createStmt);

        Pipe pipe = pm.mayGetPipe(name).get();
        Assertions.assertEquals(Pipe.State.RUNNING, pipe.getState());

        // create if not exists
        CreatePipeStmt createAgain = createStmt;
        Assertions.assertThrows(SemanticException.class, () -> pm.createPipe(ctx, createAgain));
        sql = "create pipe if not exists p_crud as insert into tbl1 " +
                "select * from files('path'='fake://pipe', 'format'='parquet')";
        createStmt = (CreatePipeStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        pm.createPipe(ctx, createStmt);

        // create or replace
        String createOrReplaceSql = "create or replace pipe p_crud as insert into tbl1 " +
                "select * from files('path'='fake://pipe', 'format'='parquet')";
        CreatePipeStmt createOrReplace = (CreatePipeStmt) UtFrameUtils.parseStmtWithNewParser(createOrReplaceSql, ctx);
        long previousId = getPipe("p_crud").getId();
        pm.createPipe(ctx, createOrReplace);
        Assertions.assertNotEquals(previousId, getPipe("p_crud").getId());
        pipe = pm.mayGetPipe(name).get();

        // create or replace when not exists
        previousId = pipe.getId();
        dropPipe(name.getPipeName());
        pm.createPipe(ctx, createOrReplace);
        pipe = pm.mayGetPipe(name).get();
        Assertions.assertNotEquals(previousId, pipe.getId());

        // pause
        sql = "alter pipe p_crud suspend";
        AlterPipeStmt pauseStmt = (AlterPipeStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        pm.alterPipe(pauseStmt);
        pm.alterPipe(pauseStmt);
        pm.alterPipe(pauseStmt);
        Assertions.assertEquals(Pipe.State.SUSPEND, pipe.getState());

        // resume
        sql = "alter pipe p_crud resume";
        AlterPipeStmt resumeStmt = (AlterPipeStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        pm.alterPipe(resumeStmt);
        pm.alterPipe(resumeStmt);
        pm.alterPipe(resumeStmt);
        Assertions.assertEquals(Pipe.State.RUNNING, pipe.getState());

        // alter property
        sql = "alter pipe p_crud set ('auto_ingest'='false', 'BATCH_SIZE'='10GB') ";
        AlterPipeStmt alterStmt = (AlterPipeStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        pm.alterPipe(alterStmt);
        pipe = getPipe("p_crud");
        Assertions.assertEquals("{\"auto_ingest\":\"false\",\"batch_size\":\"10GB\"}", pipe.getPropertiesJson());

        // drop
        sql = "drop pipe p_crud";
        DropPipeStmt dropStmt = (DropPipeStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        pm.dropPipe(dropStmt);
        Assertions.assertFalse(pm.mayGetPipe(name).isPresent());

        // drop not existed
        DropPipeStmt finalDropStmt = dropStmt;
        Assertions.assertThrows(SemanticException.class, () -> pm.dropPipe(finalDropStmt));
        sql = "drop pipe if exists p_crud";
        dropStmt = (DropPipeStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        pm.dropPipe(dropStmt);

        // drop database
        sql = "create pipe p_crud as insert into tbl1 select * from files('path'='fake://pipe', 'format'='parquet')";
        createStmt = (CreatePipeStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        pm.createPipe(ctx, createStmt);
        sql = "create pipe p_crud1 as insert into tbl1 select * from files('path'='fake://pipe', 'format'='parquet')";
        createStmt = (CreatePipeStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        pm.createPipe(ctx, createStmt);
        long dbId = ctx.getGlobalStateMgr().getLocalMetastore().getDb(PIPE_TEST_DB).getId();
        pm.dropPipesOfDb(PIPE_TEST_DB, dbId);
        Assertions.assertEquals(0, pm.getPipesUnlock().size());
    }

    @Test
    public void showPipes() throws Exception {
        PipeManager pm = ctx.getGlobalStateMgr().getPipeManager();

        String createSql =
                "create pipe show_1 as insert into tbl1 select * from files('path'='fake://pipe', 'format'='parquet')";
        CreatePipeStmt createStmt = (CreatePipeStmt) UtFrameUtils.parseStmtWithNewParser(createSql, ctx);
        pm.createPipe(ctx, createStmt);

        createSql =
                "create pipe show_2 as insert into tbl1 select * from files('path'='fake://pipe', 'format'='parquet')";
        createStmt = (CreatePipeStmt) UtFrameUtils.parseStmtWithNewParser(createSql, ctx);
        pm.createPipe(ctx, createStmt);

        // show
        String sql = "show pipes where name like 'show%'";
        ShowPipeStmt showPipeStmt = (ShowPipeStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        ShowResultSet result = ShowExecutor.execute(showPipeStmt, ctx);
        Assertions.assertEquals(
                Arrays.asList("show_1", "RUNNING", "pipe_test_db.tbl1",
                        "{\"loadedFiles\":0,\"loadedBytes\":0,\"loadingFiles\":0}", null),
                result.getResultRows().get(0).subList(2, result.numColumns() - 1));
        Assertions.assertEquals(
                Arrays.asList("show_2", "RUNNING", "pipe_test_db.tbl1",
                        "{\"loadedFiles\":0,\"loadedBytes\":0,\"loadingFiles\":0}", null),
                result.getResultRows().get(1).subList(2, result.numColumns() - 1));

        // show by name like
        String sqlShowByNameLike = "show pipes where name like 'show%'";
        ShowPipeStmt showPipeStmtShowByNameLike = (ShowPipeStmt) UtFrameUtils.parseStmtWithNewParser(sqlShowByNameLike, ctx);
        ShowResultSet resultShowByNameLike = ShowExecutor.execute(showPipeStmtShowByNameLike, ctx);
        Assertions.assertEquals(
                Arrays.asList("show_1", "RUNNING", "pipe_test_db.tbl1",
                        "{\"loadedFiles\":0,\"loadedBytes\":0,\"loadingFiles\":0}", null),
                resultShowByNameLike.getResultRows().get(0).subList(2, resultShowByNameLike.numColumns() - 1));
        Assertions.assertEquals(
                Arrays.asList("show_2", "RUNNING", "pipe_test_db.tbl1",
                        "{\"loadedFiles\":0,\"loadedBytes\":0,\"loadingFiles\":0}", null),
                resultShowByNameLike.getResultRows().get(1).subList(2, resultShowByNameLike.numColumns() - 1));

        // show by name equal
        String sqlShowByNameEqual = "show pipes where name = 'show_1'";
        ShowPipeStmt showPipeStmtShowByNameEqual = (ShowPipeStmt) UtFrameUtils.parseStmtWithNewParser(sqlShowByNameEqual, ctx);
        ShowResultSet resultShowByNameEqual = ShowExecutor.execute(showPipeStmtShowByNameEqual, ctx);
        Assertions.assertEquals(1, resultShowByNameEqual.getResultRows().size());
        Assertions.assertEquals(
                Arrays.asList("show_1", "RUNNING", "pipe_test_db.tbl1",
                        "{\"loadedFiles\":0,\"loadedBytes\":0,\"loadingFiles\":0}", null),
                resultShowByNameEqual.getResultRows().get(0).subList(2, resultShowByNameEqual.numColumns() - 1));

        // order by a column that is NULL for both pipes
        for (String order : List.of("", " desc")) {
            ShowPipeStmt orderByNull = (ShowPipeStmt) UtFrameUtils.parseStmtWithNewParser(
                    "show pipes where name like 'show%' order by last_error" + order, ctx);
            Assertions.assertEquals(2, ShowExecutor.execute(orderByNull, ctx).getResultRows().size());
        }

        // desc
        sql = "desc pipe show_1";
        DescPipeStmt descPipeStmt = (DescPipeStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        result = ShowExecutor.execute(descPipeStmt, ctx);
        Assertions.assertEquals(
                Arrays.asList("show_1", "FILE", "pipe_test_db.tbl1", "FILE_SOURCE(path=fake://pipe)",
                        "insert into tbl1 select * from files('path'='fake://pipe', 'format'='parquet')", ""),
                result.getResultRows().get(0).subList(2, result.numColumns())
        );
    }

    @Test
    public void testDescPipeRedactsCredentials() throws Exception {
        String name = "desc_redact";
        createPipe("create pipe " + name + " as insert into tbl1 select * from files('path'='fake://pipe', " +
                "'format'='parquet', 'aws.s3.access_key'='PROBEAK123', 'aws.s3.secret_key'='PROBESECRET123')");
        try {
            DescPipeStmt stmt = (DescPipeStmt) UtFrameUtils.parseStmtWithNewParser("desc pipe " + name, ctx);
            ShowResultSet result = ShowExecutor.execute(stmt, ctx);
            String sql = result.getResultRows().get(0).get(6);
            Assertions.assertFalse(sql.contains("PROBEAK123"), sql);
            Assertions.assertFalse(sql.contains("PROBESECRET123"), sql);
            Assertions.assertTrue(sql.contains("'aws.s3.secret_key' = ***"), sql);

            // The stored SQL keeps the credentials: every batch reads its files with it.
            Assertions.assertTrue(getPipe(name).getOriginSql().contains("PROBESECRET123"));
        } finally {
            dropPipe(name);
        }
    }

    @Test
    public void testListPipes() throws Exception {
        mockRepoExecutor();
        ExecuteEnv env = Mockito.mock(ExecuteEnv.class);
        FrontendServiceImpl impl = new FrontendServiceImpl(env);
        TListPipesParams params = new TListPipesParams();

        // without identity
        Assertions.assertThrows(TException.class, () -> impl.listPipes(params));
        TUserIdentity identity = new TUserIdentity();
        identity.setUsername("root");
        identity.setHost("%");
        params.setUser_ident(identity);

        // normal
        PipeManager pm = GlobalStateMgr.getCurrentState().getPipeManager();
        String createSql =
                "create pipe list_p1 as insert into tbl1 select * from files('path'='fake://pipe', 'format'='parquet')";
        CreatePipeStmt createStmt = (CreatePipeStmt) UtFrameUtils.parseStmtWithNewParser(createSql, ctx);
        pm.createPipe(ctx, createStmt);

        Assertions.assertFalse(impl.listPipes(params).pipes.isEmpty());

        String dropSql = "drop pipe list_p1";
        DropPipeStmt dropPipeStmt = (DropPipeStmt) UtFrameUtils.parseStmtWithNewParser(dropSql, ctx);
        pm.dropPipe(dropPipeStmt);
    }

    @Test
    public void testListPipeFiles() throws Exception {
        ExecuteEnv env = Mockito.mock(ExecuteEnv.class);
        FrontendServiceImpl impl = new FrontendServiceImpl(env);

        PipeManager pm = GlobalStateMgr.getCurrentState().getPipeManager();
        String createSql =
                "create pipe list_p2 as insert into tbl1 select * from files('path'='fake://pipe', 'format'='parquet')";
        CreatePipeStmt createStmt = (CreatePipeStmt) UtFrameUtils.parseStmtWithNewParser(createSql, ctx);
        pm.createPipe(ctx, createStmt);
        long pipeId = getPipe("list_p2").getPipeId().getId();

        List<PipeFileRecord> records = Arrays.asList(
                new PipeFileRecord(pipeId, "file1", "version1", 1024),
                new PipeFileRecord(pipeId, "file2", "version1", 1024),
                new PipeFileRecord(pipeId + 100000, "orphan", "version1", 1024)
        );
        new Expectations(RepoAccessor.getInstance()) {
            {
                RepoAccessor.getInstance().listAllFiles();
                result = records;
            }
        };

        TListPipeFilesParams params = new TListPipeFilesParams();

        // without identify
        Assertions.assertThrows(TException.class, () -> impl.listPipeFiles(params));

        // normal
        TUserIdentity identity = new TUserIdentity();
        identity.setUsername("root");
        identity.setHost("%");
        params.setUser_ident(identity);
        TListPipeFilesResult result = impl.listPipeFiles(params);
        Assertions.assertEquals(2, result.getPipe_filesSize());
    }

    @Test
    public void testListPipesAndFilesCheckPrivilege() throws Exception {
        ExecuteEnv env = Mockito.mock(ExecuteEnv.class);
        FrontendServiceImpl impl = new FrontendServiceImpl(env);
        createPipe("create pipe list_priv as insert into tbl1 select * from files('path'='fake://pipe', 'format'='parquet')");
        long pipeId = getPipe("list_priv").getPipeId().getId();
        List<PipeFileRecord> records = Arrays.asList(
                new PipeFileRecord(pipeId, "file1", "version1", 1024),
                new PipeFileRecord(pipeId, "file2", "version1", 1024));
        new Expectations(RepoAccessor.getInstance()) {
            {
                RepoAccessor.getInstance().listAllFiles();
                result = records;
                minTimes = 0;
            }
        };

        String noPriv = "list_pipe_no_priv";
        String granted = "list_pipe_granted";
        starRocksAssert.ddl("create user " + noPriv);
        starRocksAssert.ddl("grant create pipe on database " + PIPE_TEST_DB + " to " + noPriv);
        starRocksAssert.ddl("grant insert on table " + PIPE_TEST_DB + ".tbl1 to " + noPriv);
        starRocksAssert.ddl("create user " + granted);
        starRocksAssert.ddl("grant usage on pipe " + PIPE_TEST_DB + ".list_priv to " + granted);
        try {
            for (String user : Arrays.asList(noPriv, granted, "root")) {
                TUserIdentity identity = new TUserIdentity();
                identity.setUsername(user);
                identity.setHost("%");
                TListPipesParams pipesParams = new TListPipesParams();
                pipesParams.setUser_ident(identity);
                TListPipeFilesParams filesParams = new TListPipeFilesParams();
                filesParams.setUser_ident(identity);

                int expectPipes = user.equals(noPriv) ? 0 : 1;
                int expectFiles = user.equals(noPriv) ? 0 : 2;
                Assertions.assertEquals(expectPipes, impl.listPipes(pipesParams).getPipesSize(), user);
                Assertions.assertEquals(expectFiles, impl.listPipeFiles(filesParams).getPipe_filesSize(), user);
            }
        } finally {
            starRocksAssert.ddl("drop user " + noPriv);
            starRocksAssert.ddl("drop user " + granted);
        }
    }

    @Test
    public void testProperty() throws Exception {
        createPipe("create pipe p_batch_size properties('batch_size'='10GB') " +
                " as insert into tbl1 select * from files('path'='fake://pipe', 'format'='parquet')");
        createPipe("create pipe p_batch_files properties('batch_files'='100') " +
                " as insert into tbl1 select * from files('path'='fake://pipe', 'format'='parquet')");
        createPipe("create pipe p_poll_interval properties('poll_interval'='100') " +
                " as insert into tbl1 select * from files('path'='fake://pipe', 'format'='parquet')");
        createPipe("create pipe p_auto_ingest properties('auto_ingest'='false') " +
                " as insert into tbl1 select * from files('path'='fake://pipe', 'format'='parquet')");
    }

    @Test
    public void testTaskProperties() throws Exception {
        mockRepoExecutor();
        String pipeName = "p_task_properties";
        createPipe("create pipe p_task_properties properties('task.insert_timeout'='20') " +
                " as insert into tbl1 select * from files('path'='fake://pipe', 'format'='parquet')");
        Pipe pipe = getPipe(pipeName);
        Assertions.assertEquals("{\"task.insert_timeout\":\"20\"}", pipe.getPropertiesJson());
        Assertions.assertEquals(ImmutableMap.of("insert_timeout", "20"), pipe.getTaskProperties());
        dropPipe(pipeName);

        // default task execution variables
        createPipe("create pipe p_task_properties " +
                " as insert into tbl1 select * from files('path'='fake://pipe', 'format'='parquet')");
        pipe = getPipe(pipeName);
        Assertions.assertEquals(ImmutableMap.of(), pipe.getTaskProperties());
    }

    @Test
    public void testInsertSqlKeepsInsertProperties() throws Exception {
        mockRepoExecutor();
        starRocksAssert.withTable("create table tbl_pk (col_int int, col_string string) primary key(col_int) " +
                "distributed by hash(col_int) properties('replication_num'='1')");
        String pipeName = "p_insert_properties";
        createPipe("create pipe p_insert_properties as insert into tbl_pk " +
                "properties('merge_condition'='col_string', 'max_filter_ratio'='0.1') " +
                "select * from files('path'='fake://pipe', 'format'='parquet')");
        Pipe pipe = getPipe(pipeName);
        FilePipePiece piece = new FilePipePiece();
        piece.addFile(new PipeFileRecord(pipe.getId(), "a.parquet", "v1", 1));

        // every task runs with the INSERT PROPERTIES of the pipe, otherwise merge_condition is silently ignored
        String sql = FilePipeSource.buildInsertSql(pipe, piece, "insert_label");
        InsertStmt insert = (InsertStmt) SqlParser.parse(sql, new SessionVariable()).get(0);
        Assertions.assertEquals("col_string", insert.getMergingCondition(), sql);
        Assertions.assertEquals("0.1", insert.getProperties().get("max_filter_ratio"), sql);

        // SQL rebuilt for logs and profiles still leaves them out
        Assertions.assertFalse(AstToSQLBuilder.toSQL(insert).contains("PROPERTIES"));
        dropPipe(pipeName);
    }

    @Test
    public void testInsertSql() throws Exception {
        mockRepoExecutor();
        String pipeName = "p_insert_sql";

        // select *
        {
            createPipe("create pipe p_insert_sql properties('batch_size'='10GB') " +
                    " as insert into tbl1 select * from files('path'='fake://pipe', 'format'='parquet')");
            Pipe pipe = getPipe(pipeName);
            FilePipePiece piece = new FilePipePiece();
            piece.addFile(new PipeFileRecord(pipe.getId(), "a.parquet", "v1", 1));
            piece.addFile(new PipeFileRecord(pipe.getId(), "b.parquet", "v1", 1));
            String sql = FilePipeSource.buildInsertSql(pipe, piece, "insert_label");
            Assertions.assertEquals("INSERT INTO `tbl1` WITH LABEL `insert_label` SELECT *\n" +
                    "FROM FILES(\"format\" = \"parquet\", \"path\" = \"a.parquet,b.parquet\")", sql);
            dropPipe(pipeName);
        }

        // select col
        {
            createPipe("create pipe p_insert_sql properties('batch_size'='10GB') " +
                    " as insert into tbl1 select col_int, col_string from files('path'='fake://pipe', 'format'='parquet')");
            Pipe pipe = getPipe(pipeName);
            FilePipePiece piece = new FilePipePiece();
            piece.addFile(new PipeFileRecord(pipe.getId(), "a.parquet", "v1", 1));
            piece.addFile(new PipeFileRecord(pipe.getId(), "b.parquet", "v1", 1));
            String sql = FilePipeSource.buildInsertSql(pipe, piece, "insert_label");
            Assertions.assertEquals("INSERT INTO `tbl1` WITH LABEL `insert_label` SELECT `col_int`, `col_string`\n" +
                    "FROM FILES(\"format\" = \"parquet\", \"path\" = \"a.parquet,b.parquet\")", sql);
            dropPipe(pipeName);
        }

        // specify target columns
        {
            createPipe("create pipe p_insert_sql properties('batch_size'='10GB') " +
                    " as insert into tbl1 (col_int) select col_int from files('path'='fake://pipe', 'format'='parquet')");
            Pipe pipe = getPipe(pipeName);
            FilePipePiece piece = new FilePipePiece();
            piece.addFile(new PipeFileRecord(pipe.getId(), "a.parquet", "v1", 1));
            piece.addFile(new PipeFileRecord(pipe.getId(), "b.parquet", "v1", 1));
            String sql = FilePipeSource.buildInsertSql(pipe, piece, "insert_label");
            Assertions.assertEquals("INSERT INTO `tbl1` " +
                    "WITH LABEL `insert_label` " +
                    "(`col_int`) SELECT `col_int`\n" +
                    "FROM FILES(\"format\" = \"parquet\", \"path\" = \"a.parquet,b.parquet\")", sql);
            SqlParser.parse(sql, new SessionVariable());
            dropPipe(pipeName);
        }
    }

    @Test
    public void testRecovery() throws Exception {
        mockRepoExecutor();
        PipeManager pm = ctx.getGlobalStateMgr().getPipeManager();
        pm.clear();

        UtFrameUtils.PseudoJournalReplayer.resetFollowerJournalQueue();
        new UtFrameUtils.PseudoImage();
        long dbId = ctx.getGlobalStateMgr().getLocalMetastore().getDb(PIPE_TEST_DB).getId();
        pm.dropPipesOfDb(PIPE_TEST_DB, dbId);

        // create pipe 1
        String sql =
                "create pipe p_crash as insert into tbl select * from files('path'='fake://pipe', 'format'='parquet')";
        createPipe(sql);
        UtFrameUtils.PseudoImage image1 = new UtFrameUtils.PseudoImage();
        pm.getRepo().save(image1.getImageWriter());

        // loading file and crash
        String name = "p_crash";
        Pipe pipe = getPipe(name);
        pipe.getFileRunner().poll();
        pipe.getFileRunner().schedule();
        Assertions.assertEquals(1, pipe.getFileRunner().getRunningTasks().size());
        Assertions.assertTrue(StringUtils.isNotEmpty(pipe.getFileRunner().getRunningTasks().get(0).getUniqueTaskName()));

        // recover when transaction failed
        {
            PipeManager pm1 = new PipeManager();
            FileListRepo repo = pipe.getPipeSource().getFileListRepo();
            SRMetaBlockReader reader = new SRMetaBlockReaderV2(image1.getJsonReader());
            pm1.getRepo().load(reader);
            reader.close();
            Assertions.assertEquals(pm.getPipesUnlock(), pm1.getPipesUnlock());
            pipe = pm1.mayGetPipe(new PipeName(PIPE_TEST_DB, name)).get();
            Assertions.assertFalse(pipe.getFileRunner().isRecovered());
            Assertions.assertFalse(pipe.getFileRunner().isRunnable());

            pipe.getFileRunner().recovery();
            Assertions.assertEquals(1, repo.listFilesByState(FileListRepo.PipeFileState.ERROR, 0).size());
            Assertions.assertTrue(pipe.getFileRunner().isRecovered());
            Assertions.assertTrue(pipe.getFileRunner().isRunnable());
        }

        // recover when transaction committed
        {
            FileListRepo repo = pipe.getPipeSource().getFileListRepo();
            repo.updateFileState(repo.listFilesByState(FileListRepo.PipeFileState.ERROR, 0),
                    FileListRepo.PipeFileState.LOADING, "insert-label");
            new MockUp<GlobalTransactionMgr>() {
                @Mock
                public TransactionStateSnapshot getLabelStatus(long dbId, String label) {
                    return new TransactionStateSnapshot(TransactionStatus.COMMITTED, "");
                }
            };

            PipeManager pm1 = new PipeManager();
            SRMetaBlockReader reader = new SRMetaBlockReaderV2(image1.getJsonReader());
            pm1.getRepo().load(reader);
            reader.close();
            Assertions.assertEquals(pm.getPipesUnlock(), pm1.getPipesUnlock());
            pipe = pm1.mayGetPipe(new PipeName(PIPE_TEST_DB, name)).get();
            Assertions.assertFalse(pipe.getFileRunner().isRecovered());
            Assertions.assertFalse(pipe.getFileRunner().isRunnable());

            pipe.getFileRunner().recovery();
            Assertions.assertEquals(1, repo.listFilesByState(FileListRepo.PipeFileState.FINISHED, 0).size());
            Assertions.assertTrue(pipe.getFileRunner().isRecovered());
            Assertions.assertTrue(pipe.getFileRunner().isRunnable());
        }
    }

    @Test
    public void testRunnerRecoveredOnlyWhenCreated() throws Exception {
        mockRepoExecutor();
        createPipe("create pipe p_rec as insert into tbl1 select * from files('path'='fake://pipe', 'format'='parquet')");
        Pipe created = getPipe("p_rec");
        Assertions.assertTrue(created.getFileRunner().isRecovered());
        Assertions.assertFalse(Pipe.fromJson(created.toJson()).getFileRunner().isRecovered());
        dropPipe("p_rec");
    }

    @Test
    public void testRunnerStateIsNotPersisted() throws Exception {
        mockRepoExecutor();
        createPipe("create pipe p_json as insert into tbl1 select * from files('path'='fake://pipe', 'format'='parquet')");
        Pipe pipe = getPipe("p_json");
        pipe.getFileRunner().setLastPolledTime(42);
        String json = pipe.toJson();
        for (String field : List.of("runningTasks", "failedTaskExecutionCount", "lastPolledTime", "recovered",
                "fileRunner", "pipe")) {
            Assertions.assertFalse(json.contains("\"" + field + "\""), field);
        }
        Pipe loaded = Pipe.fromJson(json);
        Assertions.assertNotSame(pipe.getFileRunner(), loaded.getFileRunner());
        Assertions.assertSame(loaded, loaded.getFileRunner().getPipe());
        Assertions.assertEquals(0, loaded.getFileRunner().getLastPolledTime());
        dropPipe("p_json");
    }

    @Test
    public void testSchedulerRecoversFileRunnersAcrossHandoff() throws Exception {
        mockRepoExecutor();
        mockNewFileOnEachPoll();
        AtomicInteger submitted = new AtomicInteger();
        // Runs that never end: the batch is still in flight when leadership ends.
        mockTaskSubmission(() -> {
            submitted.incrementAndGet();
            return new SubmitResult("queryid", SubmitResult.SubmitStatus.SUBMITTED, new CompletableFuture<>());
        });
        Pipe pipe = preparePipe("p_hand");
        FilePipeRunner runner = pipe.getFileRunner();
        PipeManager pm = ctx.getGlobalStateMgr().getPipeManager();
        // One scheduler across the handoff: the file barrier closes again after onStopped.
        PipeScheduler scheduler = new PipeScheduler(pm);
        FilePipeScheduleHandler files = pm.getFileScheduleHandler();
        Assertions.assertSame(files, pm.getFileScheduleHandler());
        scheduler.runAfterLeaseValid();
        Assertions.assertTrue((boolean) Deencapsulation.getField(files, "recovered"));
        Assertions.assertEquals(1, runner.getRunningTasks().size());
        Assertions.assertEquals(1, submitted.get());

        scheduler.onStopped();
        Assertions.assertFalse((boolean) Deencapsulation.getField(files, "recovered"));
        Assertions.assertFalse(runner.isRecovered());
        Assertions.assertTrue(runner.getRunningTasks().isEmpty());

        // The next leader settles the loading file by its label, then loads a new file in a new batch.
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public TransactionStateSnapshot getLabelStatus(long dbId, String label) {
                return new TransactionStateSnapshot(TransactionStatus.ABORTED, "");
            }
        };
        scheduler.runAfterLeaseValid();
        Assertions.assertTrue((boolean) Deencapsulation.getField(files, "recovered"));
        Assertions.assertTrue(runner.isRecovered());
        new PipeListener(pm).runAfterLeaseValid();
        Assertions.assertTrue(runner.getLastPolledTime() > 0);
        scheduler.runAfterLeaseValid();
        Assertions.assertEquals(1, runner.getRunningTasks().size());
        Assertions.assertEquals(2, submitted.get());
        dropPipe("p_hand");
    }

    private static class CountingHandler implements PipeScheduler.Handler {
        private int cycles;
        private int stops;

        @Override
        public void runCycle(long nowMs) {
            cycles++;
        }

        @Override
        public void onLeaderStopped() {
            stops++;
        }
    }

    @Test
    public void testSchedulerRunsEveryTypeDespiteFailures() {
        PipeScheduler.Handler failing = new PipeScheduler.Handler() {
            @Override
            public void runCycle(long nowMs) {
                throw new IllegalStateException("cycle");
            }

            @Override
            public void onLeaderStopped() {
                throw new IllegalStateException("stop");
            }
        };
        CountingHandler counting = new CountingHandler();
        PipeManager manager = new PipeManager() {
            @Override
            public List<PipeScheduler.Handler> getScheduleHandlers() {
                return List.of(failing, counting);
            }
        };
        PipeScheduler scheduler = new PipeScheduler(manager);
        scheduler.runAfterLeaseValid();
        scheduler.onStopped();
        Assertions.assertEquals(1, counting.cycles);
        Assertions.assertEquals(1, counting.stops);
    }

    @Test
    public void testUnrecoveredFilePipeDoesNotHoldBackOtherTypes() throws Exception {
        mockRepoExecutor();
        Pipe pipe = preparePipe("p_unrec");
        CountingHandler counting = new CountingHandler();
        PipeManager manager = new PipeManager() {
            @Override
            public List<PipeScheduler.Handler> getScheduleHandlers() {
                return List.of(getFileScheduleHandler(), counting);
            }
        };
        manager.putPipe(pipe);
        pipe.getFileRunner().resetForLeaderHandoff();
        new MockUp<FilePipeRunner>() {
            @Mock
            public void recovery() {
                throw new IllegalStateException("file list unavailable");
            }
        };
        new PipeScheduler(manager).runAfterLeaseValid();
        Assertions.assertFalse((boolean) Deencapsulation.getField(manager.getFileScheduleHandler(), "recovered"));
        Assertions.assertEquals(1, counting.cycles);
        dropPipe("p_unrec");
    }

    @Test
    public void testFinalizeCountsOnReplayedLoadStatus() throws Exception {
        mockRepoExecutor();
        Pipe pipe = preparePipe("p_ls");
        CompletableFuture<Constants.TaskRunState> future = new CompletableFuture<>();
        mockTaskSubmission(() -> new SubmitResult("queryid", SubmitResult.SubmitStatus.SUBMITTED, future));
        pipe.getFileRunner().schedule(); // build the task and submit it
        Assertions.assertEquals(1, pipe.getFileRunner().getRunningTasks().size());

        // A replayed ALTER replaces load_status while the batch is in flight: the batch counts on the new one.
        Pipe.LoadStatus replayed = new Pipe.LoadStatus();
        replayed.loadedFiles = 100;
        replayed.loadingFiles = 1;
        AlterPipeLog log = new AlterPipeLog(pipe.getPipeId());
        log.setLoadStatus(replayed);
        ctx.getGlobalStateMgr().getPipeManager().getRepo().replayAlterPipe(log);

        future.complete(Constants.TaskRunState.SUCCESS);
        pipe.getFileRunner().schedule(); // the run succeeded: finalize the batch
        Assertions.assertTrue(pipe.getFileRunner().getRunningTasks().isEmpty());
        Assertions.assertEquals(101, pipe.getLoadStatus().loadedFiles);
        dropPipe("p_ls");
    }

    @Test
    public void testReplayedSuspendLeavesTasksAlone() throws Exception {
        mockRepoExecutor();
        Pipe pipe = preparePipe("p_rs");
        CompletableFuture<Constants.TaskRunState> future = new CompletableFuture<>();
        mockTaskSubmission(() -> new SubmitResult("queryid", SubmitResult.SubmitStatus.SUBMITTED, future));
        pipe.getFileRunner().schedule(); // build the task and submit it
        PipeTaskDesc task = pipe.getFileRunner().getRunningTasks().get(0);
        Assertions.assertTrue(task.isRunning());
        long loading = pipe.getLoadStatus().loadingFiles;
        Assertions.assertEquals(1, loading);
        AtomicInteger interrupts = new AtomicInteger();
        new MockUp<PipeTaskDesc>() {
            @Mock
            public void interrupt(Invocation inv) {
                interrupts.incrementAndGet();
                inv.proceed();
            }
        };

        // A follower replays the leader's SUSPEND: it only sets the state.
        AlterPipeLog log = new AlterPipeLog(pipe.getPipeId());
        log.setState(Pipe.State.SUSPEND);
        ctx.getGlobalStateMgr().getPipeManager().getRepo().replayAlterPipe(log);
        Assertions.assertEquals(Pipe.State.SUSPEND, pipe.getState());
        Assertions.assertSame(task, pipe.getFileRunner().getRunningTasks().get(0));
        Assertions.assertTrue(task.isRunning());
        Assertions.assertEquals(loading, pipe.getLoadStatus().loadingFiles);
        Assertions.assertEquals(0, interrupts.get());

        // Suspending on the leader does interrupt the task.
        pipe.setState(Pipe.State.RUNNING);
        pipe.suspend(false);
        Assertions.assertEquals(1, interrupts.get());
        Assertions.assertEquals(0, pipe.getLoadStatus().loadingFiles);
        dropPipe("p_rs");
    }

    @Test
    public void testInspectPipes() throws Exception {
        ConnectContext newCtx = UtFrameUtils.initCtxForNewPrivilege(UserIdentity.ROOT);
        newCtx.setDatabase(PIPE_TEST_DB);
        newCtx.setThreadLocalInfo();
        createPipe("create pipe p_inspect as insert into tbl " +
                "select * from files('path'='fake://pipe', 'format'='parquet')");

        String sql = "select inspect_all_pipes()";
        String plan = UtFrameUtils.getFragmentPlan(newCtx, sql);
        Assertions.assertTrue(plan.contains("name"));
    }
}
