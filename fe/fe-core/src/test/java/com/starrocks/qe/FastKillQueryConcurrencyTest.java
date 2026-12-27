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

package com.starrocks.qe;

import com.starrocks.authorization.PrivilegeType;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.ProfilingExecPlan;
import com.starrocks.common.util.RuntimeProfile;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.mysql.MysqlChannel;
import com.starrocks.mysql.MysqlCommand;
import com.starrocks.proto.PPlanFragmentCancelReason;
import com.starrocks.qe.scheduler.Coordinator;
import com.starrocks.qe.scheduler.dag.JobSpec;
import com.starrocks.qe.scheduler.slot.LogicalSlot;
import com.starrocks.qe.scheduler.slot.SlotProvider;
import com.starrocks.rpc.RpcException;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.service.ExecuteEnv;
import com.starrocks.sql.ExplainAnalyzer;
import com.starrocks.sql.OptimisticVersion;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.analyzer.Authorizer;
import com.starrocks.sql.analyzer.PlannerMetaLocker;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.pattern.Pattern;
import com.starrocks.sql.optimizer.rule.RuleType;
import com.starrocks.sql.optimizer.rule.transformation.materialization.rule.BaseMaterializedViewRewriteRule;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.thrift.TDescriptorTable;
import com.starrocks.thrift.TQueryOptions;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Expectations;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.xnio.StreamConnection;

import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class FastKillQueryConcurrencyTest {
    private static ConnectContext adminCtx;
    private static StarRocksAssert starRocksAssert;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        adminCtx = UtFrameUtils.initCtxForNewPrivilege(UserIdentity.ROOT);
        starRocksAssert = new StarRocksAssert(adminCtx);
        starRocksAssert.withDatabase("test_fast_kill").useDatabase("test_fast_kill");
        starRocksAssert.withTable("CREATE TABLE t_fast_kill (k1 INT, v1 INT) " +
                "DISTRIBUTED BY HASH(k1) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
    }

    @Test
    public void testCancellationSurvivesLateInstallationAndReparse() {
        ConnectContext ctx = new ConnectContext();
        ctx.beginStatement(UUID.randomUUID());
        StatementCancellation original = ctx.getActiveStatement();
        original.cancel("kill during parse");
        for (int attempt = 0; attempt < 2; attempt++) {
            StmtExecutor executor = new StmtExecutor(ctx,
                    SqlParser.parseSingleStatement("select 1", SqlModeHelper.MODE_DEFAULT));
            ctx.installExecutor(executor);
            Assertions.assertThrows(StatementCancellation.Cancelled.class, ctx::checkQueryCancelled);
        }
        ctx.finishStatement();
        ctx.beginStatement(UUID.randomUUID());
        ctx.installExecutor(new StmtExecutor(ctx,
                SqlParser.parseSingleStatement("select 2", SqlModeHelper.MODE_DEFAULT)));
        original.cancel("late duplicate");
        Assertions.assertDoesNotThrow(ctx::checkQueryCancelled);
    }

    @Test
    public void testKillDuringPlanningStopsBeforeCoordinatorAndCancelsLateChild() {
        ConnectContext ctx = new ConnectContext();
        ctx.beginStatement(UUID.randomUUID());
        StmtExecutor executor = new StmtExecutor(ctx,
                SqlParser.parseSingleStatement("select 1", SqlModeHelper.MODE_DEFAULT));
        ctx.installExecutor(executor);
        ctx.getActiveStatement().cancel("kill during planning");
        Assertions.assertThrows(StatementCancellation.Cancelled.class, ctx::checkQueryCancelled);

        StmtExecutor child = new StmtExecutor(ctx,
                SqlParser.parseSingleStatement("select 2", SqlModeHelper.MODE_DEFAULT));
        executor.registerSubStmtExecutor(child);
        Assertions.assertThrows(StatementCancellation.Cancelled.class, child::checkQueryCancelled);
    }

    @Test
    public void testKillQueryDoesNotMisKillReusedConnectionAcrossAuthBarrier(
            @Mocked StreamConnection connection) throws Exception {
        ConnectContext targetCtx = createRegisteredContext(connection, 201, "target_user");
        CountDownLatch authEntered = new CountDownLatch(1);
        CountDownLatch releaseAuth = new CountDownLatch(1);
        new MockUp<Authorizer>() {
            @Mock
            public void checkSystemAction(ConnectContext context, PrivilegeType privilegeType) throws Exception {
                authEntered.countDown();
                Assertions.assertTrue(releaseAuth.await(5, TimeUnit.SECONDS));
            }
        };
        try {
            UUID firstId = UUIDUtil.genUUID();
            targetCtx.beginStatement(firstId);
            StmtExecutor firstExec = new StmtExecutor(targetCtx,
                    SqlParser.parseSingleStatement("select 1", SqlModeHelper.MODE_DEFAULT));
            targetCtx.installExecutor(firstExec);

            CompletableFuture<ConnectContext> killFuture = CompletableFuture.supplyAsync(() -> {
                try {
                    return executeKillQuery(firstId.toString());
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });

            Assertions.assertTrue(authEntered.await(5, TimeUnit.SECONDS));

            // Pooled connection finishes statement 1 and begins statement 2 while KILL is checking privileges.
            targetCtx.finishStatement();
            targetCtx.getState().reset();
            UUID secondId = UUIDUtil.genUUID();
            targetCtx.beginStatement(secondId);
            StmtExecutor secondExec = new StmtExecutor(targetCtx,
                    SqlParser.parseSingleStatement("select 2", SqlModeHelper.MODE_DEFAULT));
            targetCtx.installExecutor(secondExec);

            releaseAuth.countDown();
            ConnectContext killerResult = killFuture.get(5, TimeUnit.SECONDS);
            Assertions.assertEquals(QueryState.MysqlStateType.OK, killerResult.getState().getStateType());

            // Statement 2 must not be cancelled and must not receive ERR_QUERY_INTERRUPTED.
            Assertions.assertFalse(secondExec.isCancelled());
            Assertions.assertFalse(targetCtx.isStatementCancelled());
            Assertions.assertNull(targetCtx.getState().getErrorCode());
            Assertions.assertDoesNotThrow(targetCtx::checkQueryCancelled);
        } finally {
            releaseAuth.countDown();
            ExecuteEnv.getInstance().getScheduler().unregisterConnection(targetCtx);
        }
    }

    @Test
    public void testNoopAndIdleCustomQueryIdDoNotMatchOrMisKill(
            @Mocked StreamConnection connection) throws Exception {
        ConnectContext targetCtx = createRegisteredContext(connection, 202, "root");
        try {
            // Simulate COM_STMT_PREPARE (NOOP) where finalizeCommand returns early and processOnce finally cleans up.
            UUID prepId = UUIDUtil.genUUID();
            targetCtx.beginStatement(prepId);
            targetCtx.getState().setStateType(QueryState.MysqlStateType.NOOP);
            targetCtx.finishStatement();

            Assertions.assertNull(ExecuteEnv.getInstance().getScheduler().findContextByQueryId(prepId.toString()));
            ConnectContext res = executeKillQuery(prepId.toString());
            Assertions.assertEquals(QueryState.MysqlStateType.ERR, res.getState().getStateType());
            Assertions.assertEquals("Unknown query id: " + prepId, res.getState().getErrorMessage());

            // Simulate SET custom_query_id='idle_job' finished on a managed connection (connection is now idle).
            targetCtx.getSessionVariable().setCustomQueryId("idle_job");
            Assertions.assertNull(ExecuteEnv.getInstance().getScheduler().findContextByCustomQueryId("idle_job"));

            // Once the next statement begins, its handle snapshots custom_query_id and binds cancellation to it.
            UUID nextId = UUIDUtil.genUUID();
            targetCtx.beginStatement(nextId);
            StmtExecutor exec = new StmtExecutor(targetCtx,
                    SqlParser.parseSingleStatement("select 1", SqlModeHelper.MODE_DEFAULT));
            targetCtx.installExecutor(exec);
            Assertions.assertSame(targetCtx,
                    ExecuteEnv.getInstance().getScheduler().findContextByCustomQueryId("idle_job"));

            ConnectContext killRes = executeKillQuery("idle_job");
            Assertions.assertEquals(QueryState.MysqlStateType.OK, killRes.getState().getStateType());
            Assertions.assertTrue(exec.isCancelled());
            Assertions.assertEquals(ErrorCode.ERR_QUERY_INTERRUPTED, targetCtx.getState().getErrorCode());
        } finally {
            ExecuteEnv.getInstance().getScheduler().unregisterConnection(targetCtx);
        }
    }

    @Test
    public void testUserVariableHintSubQueryKillableByOuterAndSubQueryId(
            @Mocked StreamConnection connection) throws Exception {
        ConnectContext targetCtx = createRegisteredContext(connection, 203, "root");
        try {
            // Case 1: KILL by outer queryId while subquery is active.
            UUID outerId = UUIDUtil.genUUID();
            UUID subId = UUIDUtil.genUUID();
            targetCtx.beginStatement(outerId);
            StmtExecutor parentExec = new StmtExecutor(targetCtx,
                    SqlParser.parseSingleStatement("select 1", SqlModeHelper.MODE_DEFAULT));
            targetCtx.installExecutor(parentExec);
            targetCtx.beginSubQuery(subId);
            StmtExecutor subExec = StmtExecutor.newInternalExecutor(targetCtx,
                    SqlParser.parseSingleStatement("select 2", SqlModeHelper.MODE_DEFAULT));
            parentExec.registerSubStmtExecutor(subExec);

            Assertions.assertSame(targetCtx,
                    ExecuteEnv.getInstance().getScheduler().findContextByQueryId(outerId.toString()));
            Assertions.assertSame(targetCtx,
                    ExecuteEnv.getInstance().getScheduler().findContextByQueryId(subId.toString()));

            ConnectContext killOuter = executeKillQuery(outerId.toString());
            Assertions.assertEquals(QueryState.MysqlStateType.OK, killOuter.getState().getStateType());
            Assertions.assertTrue(parentExec.isCancelled());
            Assertions.assertTrue(subExec.isCancelled());

            targetCtx.endSubQuery(outerId);
            targetCtx.getState().reset();
            Assertions.assertThrows(StatementCancellation.Cancelled.class, parentExec::checkQueryCancelled);
            targetCtx.finishStatement();

            // Case 2: KILL by subquery UUID while subquery is active.
            UUID outerId2 = UUIDUtil.genUUID();
            UUID subId2 = UUIDUtil.genUUID();
            targetCtx.beginStatement(outerId2);
            StmtExecutor parentExec2 = new StmtExecutor(targetCtx,
                    SqlParser.parseSingleStatement("select 1", SqlModeHelper.MODE_DEFAULT));
            targetCtx.installExecutor(parentExec2);
            targetCtx.beginSubQuery(subId2);
            StmtExecutor subExec2 = StmtExecutor.newInternalExecutor(targetCtx,
                    SqlParser.parseSingleStatement("select 2", SqlModeHelper.MODE_DEFAULT));
            parentExec2.registerSubStmtExecutor(subExec2);

            ConnectContext killSub = executeKillQuery(subId2.toString());
            Assertions.assertEquals(QueryState.MysqlStateType.OK, killSub.getState().getStateType());
            Assertions.assertTrue(parentExec2.isCancelled());
            Assertions.assertTrue(subExec2.isCancelled());
        } finally {
            ExecuteEnv.getInstance().getScheduler().unregisterConnection(targetCtx);
        }
    }

    @Test
    public void testMvRewriteAndCreateQueryPlanWithRetryDoNotSwallowCancellation() throws Exception {
        // 1. BaseMaterializedViewRewriteRule.transform must propagate StatementCancellation.Cancelled.
        ConnectContext mvCtx = UtFrameUtils.createDefaultCtx();
        mvCtx.beginStatement(UUIDUtil.genUUID());
        mvCtx.getActiveStatement().cancel("kill during mv rewrite");
        OptimizerContext optCtx = OptimizerFactory.mockContext(mvCtx, new ColumnRefFactory());
        BaseMaterializedViewRewriteRule rule =
                new BaseMaterializedViewRewriteRule(RuleType.TF_MV_ONLY_SCAN_RULE,
                        Pattern.create(OperatorType.LOGICAL_OLAP_SCAN)) {
                    @Override
                    public List<OptExpression> doTransform(OptExpression queryExpression, OptimizerContext context) {
                        context.checkTimeout();
                        return List.of();
                    }
                };
        Assertions.assertThrows(StatementCancellation.Cancelled.class, () -> rule.transform(null, optCtx));

        // 2. StatementPlanner.createQueryPlanWithReTry must not swallow Cancelled when schema becomes invalid.
        ConnectContext planCtx = UtFrameUtils.initCtxForNewPrivilege(UserIdentity.ROOT);
        planCtx.setDatabase("test_fast_kill");
        UUID qid = UUIDUtil.genUUID();
        planCtx.beginStatement(qid);
        planCtx.setExecutionId(UUIDUtil.toTUniqueId(qid));
        StatementBase stmt = UtFrameUtils.parseStmtWithNewParser("SELECT * FROM test_fast_kill.t_fast_kill", planCtx);
        StmtExecutor exec = new StmtExecutor(planCtx, stmt);
        planCtx.installExecutor(exec);

        AtomicInteger reAnalyzeCalls = new AtomicInteger();
        AtomicBoolean cancelledOnce = new AtomicBoolean();
        new MockUp<StatementPlanner>() {
            @Mock
            public Set<OlapTable> reAnalyzeStmt(Invocation inv, StatementBase queryStmt, ConnectContext session,
                                                PlannerMetaLocker locker) {
                reAnalyzeCalls.incrementAndGet();
                return inv.proceed();
            }
        };
        new MockUp<OptimisticVersion>() {
            @Mock
            public boolean validateTableUpdate(OlapTable olapTable, long planStartTime) {
                return false;
            }
        };
        new MockUp<OptimizerContext>() {
            @Mock
            public void checkTimeout(Invocation inv) {
                if (cancelledOnce.compareAndSet(false, true)) {
                    planCtx.getActiveStatement().cancel("kill during optimization");
                }
                inv.proceed();
            }
        };
        try {
            Assertions.assertThrows(StatementCancellation.Cancelled.class, () -> StatementPlanner.plan(stmt, planCtx));
            Assertions.assertEquals(0, reAnalyzeCalls.get());
        } finally {
            planCtx.finishStatement();
        }
    }

    @Test
    public void testCheckTimeoutPreservesTimeoutErrorAndErrType(@Mocked MysqlChannel channel) throws Exception {
        ConnectContext ctx = UtFrameUtils.initCtxForNewPrivilege(UserIdentity.ROOT);
        ctx.mysqlChannel = channel;
        new Expectations() {
            {
                channel.getRemoteHostPortString();
                result = "127.0.0.1:12345";
                minTimes = 0;
            }
        };
        UUID qid = UUIDUtil.genUUID();
        ctx.setCommand(MysqlCommand.COM_QUERY);
        ctx.beginStatement(qid);
        ctx.setExecutionId(UUIDUtil.toTUniqueId(qid));
        ctx.setStartTime();
        ctx.getSessionVariable().setQueryTimeoutS(1);
        StatementBase stmt = UtFrameUtils.parseStmtWithNewParser("SELECT 1", ctx);
        StmtExecutor exec = new StmtExecutor(ctx, stmt);
        ctx.installExecutor(exec);

        new MockUp<StatementPlanner>() {
            @Mock
            public ExecPlan plan(StatementBase s, ConnectContext session) {
                boolean timedOut = session.checkTimeout(session.getStartTime() + 5_000L);
                Assertions.assertTrue(timedOut);
                session.checkQueryCancelled();
                return null;
            }
        };
        try {
            exec.execute();
            Assertions.assertEquals(QueryState.MysqlStateType.ERR, ctx.getState().getStateType());
            Assertions.assertEquals(QueryState.ErrType.EXEC_TIME_OUT, ctx.getState().getErrType());
            Assertions.assertFalse(ctx.getState().getErrorMessage().startsWith("Query has been cancelled:"));
            Assertions.assertTrue(ctx.getState().getErrorMessage().toLowerCase().contains("timeout"));
        } finally {
            ctx.finishStatement();
        }
    }

    @Test
    public void testExplainAnalyzeCancellationDoesNotSendExplainResultSet() throws Exception {
        ConnectContext ctx = UtFrameUtils.initCtxForNewPrivilege(UserIdentity.ROOT);
        UUID qid = UUIDUtil.genUUID();
        ctx.setCommand(MysqlCommand.COM_QUERY);
        ctx.beginStatement(qid);
        ctx.setExecutionId(UUIDUtil.toTUniqueId(qid));
        StatementBase stmt = UtFrameUtils.parseStmtWithNewParser(
                "EXPLAIN ANALYZE SELECT * FROM test_fast_kill.t_fast_kill", ctx);
        StmtExecutor exec = new StmtExecutor(ctx, stmt);
        ctx.installExecutor(exec);

        AtomicInteger explainSent = new AtomicInteger();
        new MockUp<ExplainAnalyzer>() {
            @Mock
            public String analyze(ProfilingExecPlan plan, RuntimeProfile profile, List<Integer> fragmentIds,
                                  boolean color) {
                explainSent.incrementAndGet();
                return "unexpected explain output";
            }
        };
        new MockUp<Coordinator>() {
            @Mock
            public void execWithQueryDeployExecutor(ConnectContext context) throws Exception {
                context.getActiveStatement().cancel("kill during explain analyze");
                throw new StarRocksException("Query has been cancelled");
            }
        };
        try {
            exec.execute();
            Assertions.assertEquals(0, explainSent.get());
            Assertions.assertEquals(QueryState.MysqlStateType.ERR, ctx.getState().getStateType());
            Assertions.assertEquals(ErrorCode.ERR_QUERY_INTERRUPTED, ctx.getState().getErrorCode());
        } finally {
            ctx.finishStatement();
        }
    }

    @Test
    public void testRetryLoopDoesNotEnterExecuteExceptionHandlerAfterCancel() throws Exception {
        ConnectContext ctx = UtFrameUtils.initCtxForNewPrivilege(UserIdentity.ROOT);
        UUID qid = UUIDUtil.genUUID();
        ctx.setCommand(MysqlCommand.COM_QUERY);
        ctx.beginStatement(qid);
        ctx.setExecutionId(UUIDUtil.toTUniqueId(qid));
        StatementBase stmt = UtFrameUtils.parseStmtWithNewParser("SELECT * FROM test_fast_kill.t_fast_kill", ctx);
        StmtExecutor exec = new StmtExecutor(ctx, stmt);
        ctx.installExecutor(exec);

        AtomicInteger handlerCalls = new AtomicInteger();
        new MockUp<ExecuteExceptionHandler>() {
            @Mock
            public void handle(Exception e, ExecuteExceptionHandler.RetryContext retryContext) {
                handlerCalls.incrementAndGet();
            }
        };
        new MockUp<Coordinator>() {
            @Mock
            public void execWithQueryDeployExecutor(ConnectContext context) throws Exception {
                context.getActiveStatement().cancel("kill before retry handler");
                throw new RpcException("127.0.0.1", "transient rpc error");
            }
        };
        try {
            exec.execute();
            Assertions.assertEquals(0, handlerCalls.get());
            Assertions.assertEquals(QueryState.MysqlStateType.ERR, ctx.getState().getStateType());
            Assertions.assertEquals(ErrorCode.ERR_QUERY_INTERRUPTED, ctx.getState().getErrorCode());
        } finally {
            ctx.finishStatement();
        }
    }

    @Test
    public void testQueryQueueMaybeWaitCancelsImmediatelyAfterRequireSlotWindow() throws Exception {
        DefaultCoordinator coord = Mockito.mock(DefaultCoordinator.class);
        JobSpec jobSpec = Mockito.mock(JobSpec.class);
        ConnectContext ctx = UtFrameUtils.initCtxForNewPrivilege(UserIdentity.ROOT);
        UUID qid = UUIDUtil.genUUID();
        TUniqueId tqid = UUIDUtil.toTUniqueId(qid);
        ctx.setQueryId(qid);
        ctx.setExecutionId(tqid);
        ctx.setStartTime();

        AtomicBoolean cancelled = new AtomicBoolean(false);
        AtomicReference<LogicalSlot> cancelledSlot = new AtomicReference<>();
        SlotProvider provider = new SlotProvider() {
            @Override
            public Future<LogicalSlot> requireSlot(LogicalSlot slot) {
                // Simulate KILL arriving right in the setSlot -> requireSlot window:
                // cancelSlotRequirement already missed this slot, and future would block for 300s.
                cancelled.set(true);
                return new CompletableFuture<>();
            }

            @Override
            public void cancelSlotRequirement(LogicalSlot slot) {
                cancelledSlot.set(slot);
            }

            @Override
            public void releaseSlot(LogicalSlot slot) {
            }
        };

        TQueryOptions options = new TQueryOptions();
        options.setQuery_timeout(30);
        Mockito.when(coord.getQueryId()).thenReturn(tqid);
        Mockito.when(coord.getJobSpec()).thenReturn(jobSpec);
        Mockito.when(jobSpec.getSlotProvider()).thenReturn(provider);
        Mockito.when(jobSpec.isQueryType()).thenReturn(true);
        Mockito.when(jobSpec.getResourceGroup()).thenReturn(null);
        Mockito.when(jobSpec.getQueryOptions()).thenReturn(options);
        Mockito.when(jobSpec.isStatisticsJob()).thenReturn(false);
        Mockito.when(coord.getFragments()).thenReturn(List.of());
        Mockito.when(coord.isLoadType()).thenReturn(false);
        Mockito.when(coord.isCancelled()).thenAnswer(invocation -> cancelled.get());

        Assertions.assertThrows(StarRocksException.class,
                () -> QueryQueueManager.getInstance().maybeWait(ctx, coord));
        Assertions.assertNotNull(cancelledSlot.get());
        Assertions.assertFalse(ctx.isPending());
    }

    @Test
    public void testClearExportStatusResetsCancellationStateForRetry() throws Exception {
        ConnectContext ctx = UtFrameUtils.initCtxForNewPrivilege(UserIdentity.ROOT);
        UUID qid = UUIDUtil.genUUID();
        ctx.setQueryId(qid);
        ctx.setExecutionId(UUIDUtil.toTUniqueId(qid));

        DefaultCoordinator coord = new DefaultCoordinator.Factory().createQueryScheduler(
                ctx, List.of(), List.of(), new TDescriptorTable(), null);
        coord.cancel(PPlanFragmentCancelReason.INTERNAL_ERROR, "worker died");
        Assertions.assertTrue(coord.isCancelled());
        Assertions.assertFalse(coord.getExecStatus().ok());

        coord.clearExportStatus();
        Assertions.assertFalse(coord.isCancelled());
        Assertions.assertTrue(coord.getExecStatus().ok());

        coord.cancel(PPlanFragmentCancelReason.USER_CANCEL, "cancelled on retry");
        Assertions.assertTrue(coord.isCancelled());
    }

    private ConnectContext createRegisteredContext(StreamConnection connection, int connectionId, String user) {
        ConnectContext ctx = new ConnectContext(connection);
        ctx.setCurrentUserIdentity(UserIdentity.createAnalyzedUserIdentWithIp(user, "%"));
        ctx.setQualifiedUser(user);
        ctx.setGlobalStateMgr(GlobalStateMgr.getCurrentState());
        ctx.setConnectionId(connectionId);
        ExecuteEnv.getInstance().getScheduler().registerConnection(ctx);
        return ctx;
    }

    private ConnectContext executeKillQuery(String queryId) throws Exception {
        ConnectContext killerCtx = UtFrameUtils.initCtxForNewPrivilege(UserIdentity.ROOT);
        killerCtx.setForwardTimes(1);
        StatementBase killStmt = UtFrameUtils.parseStmtWithNewParser("kill query '" + queryId + "'", killerCtx);
        StmtExecutor killExecutor = new StmtExecutor(killerCtx, killStmt);
        killExecutor.execute();
        return killerCtx;
    }
}
