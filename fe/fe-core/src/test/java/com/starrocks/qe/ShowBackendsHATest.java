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

import com.starrocks.common.ErrorCode;
import com.starrocks.common.Pair;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.proc.BackendsProcDir;
import com.starrocks.ha.BDBHA;
import com.starrocks.ha.FrontendNodeType;
import com.starrocks.ha.HAProtocol;
import com.starrocks.ha.LeaderInfo;
import com.starrocks.rpc.ThriftConnectionPool;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.NodeMgr;
import com.starrocks.server.RunMode;
import com.starrocks.sql.analyzer.Authorizer;
import com.starrocks.sql.ast.KillStmt;
import com.starrocks.sql.ast.OriginStatement;
import com.starrocks.sql.ast.ShowBackendsStmt;
import com.starrocks.sql.ast.ShowComputeNodesStmt;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.thrift.TMasterOpResult;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.apache.thrift.TApplicationException;
import org.apache.thrift.TException;
import org.apache.thrift.transport.TTransportException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.SocketTimeoutException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ShowBackendsHATest {
    private final NodeMgr nodes = new NodeMgr();
    private final BDBHA ha = new BDBHA(null, "f1");
    private ConnectContext context;
    private FrontendNodeType role = FrontendNodeType.FOLLOWER;
    private boolean readable = true;
    private boolean ready = true;
    private boolean promoting;
    private int forwards;
    private int killForwards;
    private String killResponse;
    private final List<String> targets = new ArrayList<>();
    private int checks;
    private int results;
    private boolean denied;
    private boolean remoteDenied;
    private TException failure;
    private Runnable onForward = () -> { };
    private Runnable onKillForward = () -> { };

    @BeforeEach
    public void setUp() {
        nodes.setLeader(new LeaderInfo("f2", 8030, 9020));
        Deencapsulation.setField(nodes, "isElectable", true);
        context = ConnectContext.build();
        context.setThreadLocalInfo();
        context.setQueryId(UUID.randomUUID());
        new MockUp<GlobalStateMgr>() {
            @Mock
            public NodeMgr getNodeMgr() {
                return nodes;
            }

            @Mock
            public HAProtocol getHaProtocol() {
                return ha;
            }

            @Mock
            public FrontendNodeType getFeType() {
                return role;
            }

            @Mock
            public boolean isLeader() {
                return role == FrontendNodeType.LEADER;
            }

            @Mock
            public boolean isInTransferringToLeader() {
                return promoting;
            }

            @Mock
            public boolean isReady() {
                return ready;
            }

            @Mock
            public boolean canRead() {
                return readable;
            }
        };
        new MockUp<LeaderOpExecutor>() {
            @Mock
            public void execute(Invocation invocation) throws TException {
                LeaderOpExecutor op = invocation.getInvokedInstance();
                if (Deencapsulation.getField(op, "parsedStmt") instanceof KillStmt) {
                    killForwards++;
                    onKillForward.run();
                    TMasterOpResult response = new TMasterOpResult();
                    response.setState(killResponse);
                    op.setResult(response);
                    return;
                }
                forwards++;
                Pair<String, Integer> target = Deencapsulation.getField(op, "ipAndPort");
                targets.add(target.first);
                onForward.run();
                if (failure != null) {
                    throw failure;
                }
                TMasterOpResult result = new TMasterOpResult();
                if (remoteDenied) {
                    result.setState("ERR");
                    context.getState().setError("access denied by leader");
                }
                op.setResult(result);
            }
        };
        new MockUp<Authorizer>() {
            @Mock
            public void check(StatementBase statement, ConnectContext ctx) {
                assertSame(context, ctx);
                checks++;
                if (denied) {
                    throw new IllegalStateException("denied by local privilege check");
                }
            }
        };
    }

    @AfterEach
    public void tearDown() {
        ConnectContext.remove();
    }

    private StmtExecutor newShowExecutor() {
        ShowBackendsStmt stmt = new ShowBackendsStmt();
        stmt.setOrigStmt(new OriginStatement("SHOW BACKENDS", 0));
        return new StmtExecutor(context, stmt) {
            @Override
            public void sendShowResult(ShowResultSet result) {
                results++;
                context.getState().setEof();
            }
        };
    }

    private StmtExecutor execute() throws Exception {
        StmtExecutor executor = newShowExecutor();
        context.setExecutor(executor);
        executor.execute();
        return executor;
    }

    private boolean forwards(StatementBase stmt) {
        StmtExecutor executor = new StmtExecutor(context, stmt);
        Deencapsulation.setField(executor, "redirectStatus", RedirectStatus.getRedirectStatus(stmt));
        return executor.isForwardToLeader();
    }

    private void assertLocal(StmtExecutor executor) {
        assertFalse(context.getState().isError(), context.getState().getErrorMessage());
        assertFalse(executor.isForwardToLeader());
        assertFalse(context.isForward());
        assertNull(executor.getLeaderOpExecutor());
        assertEquals(1, checks);
        assertEquals(1, results);
    }

    @Test
    public void healthyFollowerUsesLeaderReports() throws Exception {
        assertTrue(execute().isForwardToLeader());
        assertEquals(1, forwards);
        assertEquals(0, results);
    }

    @Test
    public void electionDoesNotDiscoverLeaderOverNetwork() throws Exception {
        role = FrontendNodeType.UNKNOWN;
        ready = false;
        assertLocal(execute());
        assertEquals(0, forwards);
    }

    @Test
    public void readableReplicaRemainsLocalDuringElection() {
        role = FrontendNodeType.UNKNOWN;
        assertFalse(forwards(new ShowBackendsStmt()));
        role = FrontendNodeType.FOLLOWER;
        promoting = true;
        assertFalse(forwards(new ShowBackendsStmt()));
    }

    @Test
    public void resetDuringHandoverRechecksPrivilegesLocally() throws Exception {
        failure = new TTransportException("Connection reset");
        onForward = () -> role = FrontendNodeType.UNKNOWN;
        assertLocal(execute());
        assertEquals(1, forwards);
    }

    @Test
    public void poolBorrowFailureDuringElection() throws Exception {
        failure = new TException("Connection refused");
        onForward = () -> role = FrontendNodeType.UNKNOWN;
        assertLocal(execute());
    }

    @Test
    public void newLeaderReceivesOneRetry() throws Exception {
        failure = new TTransportException("Connection reset");
        onForward = () -> {
            nodes.setLeader(new LeaderInfo("f3", 8030, 9020));
            if (forwards == 2) {
                failure = null;
            }
        };
        StmtExecutor executor = execute();
        assertFalse(context.getState().isError(), context.getState().getErrorMessage());
        assertTrue(executor.isForwardToLeader());
        assertEquals(List.of("f2", "f3"), targets);
        assertEquals(0, results);
    }

    @Test
    public void slowHealthyLeaderGetsNormalTimeoutOnce() throws Exception {
        List<ThriftConnectionPool<?>> pools = new ArrayList<>();
        failure = new TTransportException(new SocketTimeoutException());
        onForward = () -> {
            pools.add(Deencapsulation.getField(context.getExecutor().getLeaderOpExecutor(), "poolOverride"));
            if (forwards == 2) {
                failure = null;
            }
        };
        assertTrue(execute().isForwardToLeader());
        assertFalse(context.getState().isError());
        assertEquals(List.of("f2", "f2"), targets);
        assertEquals(List.of(ThriftConnectionPool.BACKEND_STATUS_POOL, ThriftConnectionPool.frontendPool), pools);
        assertEquals(0, results);
    }

    @Test
    public void cancelledProxyDoesNotReturnBackendRows() throws Exception {
        assertCancelledShowBackends(true);
    }

    @Test
    public void cancelledLocalShowDoesNotReturnBackendRows() throws Exception {
        assertCancelledShowBackends(false);
    }

    private void assertCancelledShowBackends(boolean proxy) throws Exception {
        role = FrontendNodeType.LEADER;
        StmtExecutor executor = newShowExecutor();
        if (proxy) {
            executor.setProxy();
        }
        context.setExecutor(executor);
        new MockUp<BackendsProcDir>() {
            @Mock
            public List<List<String>> getClusterBackendInfos() {
                // The leader receives KILL QUERY while SHOW BACKENDS is still collecting rows.
                context.kill(false, "killed manually");
                return List.of();
            }
        };

        executor.execute();

        assertTrue(context.getState().isError());
        assertEquals(ErrorCode.ERR_QUERY_INTERRUPTED, context.getState().getErrorCode());
        assertNull(executor.getProxyResultSet());
        assertEquals(0, results);
        assertFalse(context.isKilled());
    }

    @Test
    public void successfulProxyReturnsBackendRows() throws Exception {
        role = FrontendNodeType.LEADER;
        StmtExecutor executor = newShowExecutor();
        executor.setProxy();
        context.setExecutor(executor);

        executor.execute();

        assertEquals(QueryState.MysqlStateType.EOF, context.getState().getStateType());
        assertNotNull(executor.getProxyResultSet());
    }

    @Test
    public void acknowledgedKillDuringForwardPreventsRetry() throws Exception {
        // Reuse the session before the KILL response arrives. Only the original SHOW may be cancelled.
        StmtExecutor next = newShowExecutor();
        onKillForward = () -> context.setExecutor(next);
        killDuringForward("OK");
        execute();
        assertEquals(1, killForwards);
        assertEquals(1, forwards);
        assertEquals(0, results);
        assertTrue(context.getState().isError());
        assertEquals(ErrorCode.ERR_QUERY_INTERRUPTED, context.getState().getErrorCode());
        assertFalse(context.isKilled());
        assertFalse(context.hasPendingForwardRequest());

        assertSame(next, context.getExecutor());
        context.getState().reset();
        onForward = () -> role = FrontendNodeType.UNKNOWN;
        next.execute();
        assertLocal(next);
    }

    @Test
    public void rejectedKillDuringForwardDoesNotCancelRecovery() throws Exception {
        killDuringForward("ERR");
        assertTrue(execute().isForwardToLeader());
        assertFalse(context.getState().isError());
        assertNull(context.getState().getErrorCode());
        assertEquals(1, killForwards);
        assertEquals(List.of("f2", "f3"), targets);
    }

    private void killDuringForward(String response) {
        killResponse = response;
        failure = new TTransportException("Connection reset");
        onForward = () -> {
            if (forwards == 1) {
                assertTrue(context.hasPendingForwardRequest());
                KillStmt kill = new KillStmt(false, context.getConnectionId(), NodePosition.ZERO);
                kill.setOrigStmt(new OriginStatement("KILL QUERY " + context.getConnectionId(), 0));
                StmtExecutor killer = new StmtExecutor(ConnectContext.build(), kill);
                Deencapsulation.setField(killer, "redirectStatus", RedirectStatus.getRedirectStatus(kill));
                Deencapsulation.invoke(killer, "handleKill", context, false);
                nodes.setLeader(new LeaderInfo("f3", 8030, 9020));
            } else {
                failure = null;
            }
        };
    }

    @Test
    public void killQueryPreventsRetryOnNewLeader() throws Exception {
        assertCancelledDuringRecovery("f3", FrontendNodeType.FOLLOWER);
    }

    @Test
    public void killQueryPreventsRetryOnSlowLeader() throws Exception {
        assertCancelledDuringRecovery("f2", FrontendNodeType.FOLLOWER);
    }

    @Test
    public void killQueryPreventsLocalFallback() throws Exception {
        assertCancelledDuringRecovery("f2", FrontendNodeType.UNKNOWN);
    }

    private void assertCancelledDuringRecovery(String leader, FrontendNodeType nextRole) throws Exception {
        failure = new TTransportException(new SocketTimeoutException());
        new MockUp<NodeMgr>() {
            @Mock
            public Pair<String, Integer> getCachedLeaderIpAndRpcPort() {
                if (forwards == 0) {
                    return Pair.create("f2", 9020);
                }
                // Inject KILL QUERY after the failed RPC has left the pending request counter.
                assertFalse(context.hasPendingForwardRequest());
                if (context.getState().getErrorCode() == null) {
                    context.getState().setErrorCode(ErrorCode.ERR_QUERY_INTERRUPTED);
                    context.kill(false, "killed manually");
                }
                role = nextRole;
                return Pair.create(leader, 9020);
            }
        };
        execute();
        assertEquals(1, forwards);
        assertEquals(0, checks);
        assertEquals(0, results);
        assertFalse(context.isKilled());
        assertFalse(context.hasPendingForwardRequest());
        assertTrue(context.getState().isError());
        assertEquals(ErrorCode.ERR_QUERY_INTERRUPTED, context.getState().getErrorCode());
        assertEquals(ErrorCode.ERR_QUERY_INTERRUPTED.formatErrorMsg(), context.getState().getErrorMessage());
    }

    @Test
    public void remotePrivilegeDenialSurvivesElection() throws Exception {
        remoteDenied = true;
        onForward = () -> role = FrontendNodeType.UNKNOWN;
        StmtExecutor executor = execute();
        assertTrue(executor.isForwardToLeader());
        assertEquals("ERR", executor.getLeaderOpExecutor().getResult().getState());
        assertEquals("access denied by leader", context.getState().getErrorMessage());
        assertEquals(1, forwards);
        assertEquals(0, checks);
        assertEquals(0, results);
    }

    @Test
    public void secondFailureDoesNotRetryAgain() throws Exception {
        failure = new TTransportException("Connection reset");
        onForward = () -> nodes.setLeader(new LeaderInfo("f" + (forwards + 2), 8030, 9020));
        assertTrue(execute().isForwardToLeader());
        assertTrue(context.getState().isError());
        assertEquals(List.of("f2", "f3"), targets);
        assertEquals(0, results);
    }

    @Test
    public void localPrivilegeDenialSendsNoRows() throws Exception {
        denied = true;
        failure = new TTransportException("Connection reset");
        onForward = () -> role = FrontendNodeType.UNKNOWN;
        assertFalse(execute().isForwardToLeader());
        assertTrue(context.getState().isError());
        assertTrue(context.getState().getErrorMessage().contains("denied by local privilege check"));
        assertEquals(1, checks);
        assertEquals(0, results);
    }

    @Test
    public void promotionAfterTransportFailureDoesNotForwardToSelf() throws Exception {
        failure = new TTransportException("Connection reset");
        onForward = () -> role = FrontendNodeType.LEADER;
        assertLocal(execute());
        assertEquals(1, forwards);
    }

    @Test
    public void unchangedLeaderDoesNotHideTransportFailure() throws Exception {
        failure = new TTransportException("Connection reset");
        assertTrue(execute().isForwardToLeader());
        assertTrue(context.getState().isError());
        assertEquals(1, forwards);
        assertEquals(0, results);
    }

    @Test
    public void losingReadabilityPreventsFallback() throws Exception {
        failure = new TTransportException("Connection reset");
        onForward = () -> {
            role = FrontendNodeType.UNKNOWN;
            readable = false;
        };
        assertTrue(execute().isForwardToLeader());
        assertTrue(context.getState().isError());
        assertEquals(0, checks);
        assertEquals(0, results);
    }

    @Test
    public void applicationErrorDoesNotFallBack() throws Exception {
        failure = new TApplicationException("remote application error");
        onForward = () -> role = FrontendNodeType.UNKNOWN;
        assertTrue(execute().isForwardToLeader());
        assertTrue(context.getState().isError());
        assertEquals(0, results);
    }

    @Test
    public void expiredRequestDoesNotFallBack() throws Exception {
        context.setStartTime(Instant.EPOCH);
        failure = new TTransportException("Connection reset");
        onForward = () -> role = FrontendNodeType.UNKNOWN;
        assertTrue(execute().isForwardToLeader());
        assertTrue(context.getState().isError());
        assertEquals(0, results);
    }

    @Test
    public void explicitForwardingAndIneligibleReplicasKeepLeaderRouting() {
        role = FrontendNodeType.INIT;
        ready = false;
        assertTrue(forwards(new ShowBackendsStmt()));
        role = FrontendNodeType.UNKNOWN;
        assertTrue(forwards(new ShowComputeNodesStmt()));
        ShowBackendsStmt stmt = new ShowBackendsStmt();
        Deencapsulation.setField(context.getSessionVariable(), "forwardToLeader", true);
        assertTrue(forwards(stmt));
        Deencapsulation.setField(context.getSessionVariable(), "forwardToLeader", false);
        context.setForwardTimes(1);
        assertTrue(forwards(stmt));
        context.setForwardTimes(0);
        readable = false;
        assertTrue(forwards(stmt));
        readable = true;
        Deencapsulation.setField(nodes, "isElectable", false);
        assertTrue(forwards(stmt));
        Deencapsulation.setField(nodes, "isElectable", true);
        new MockUp<RunMode>() {
            @Mock
            public boolean isSharedNothingMode() {
                return false;
            }
        };
        assertTrue(forwards(stmt));
    }
}
