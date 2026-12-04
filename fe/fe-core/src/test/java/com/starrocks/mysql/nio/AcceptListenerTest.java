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

package com.starrocks.mysql.nio;

import com.starrocks.authentication.AuthenticationMgr;
import com.starrocks.common.ErrorCode;
import com.starrocks.mysql.MysqlAuthPacket;
import com.starrocks.mysql.MysqlProto;
import com.starrocks.mysql.NegotiateState;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.ConnectScheduler;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.VariableMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.TemporaryTableMgr;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.xnio.ChannelListener;
import org.xnio.StreamConnection;
import org.xnio.XnioWorker;
import org.xnio.channels.AcceptingChannel;
import org.xnio.conduits.ConduitStreamSourceChannel;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Consumer;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class AcceptListenerTest {

    @Test
    @SuppressWarnings("unchecked")
    public void testConnectionIdExhaustionClosesConnectionBeforeScheduling() throws Exception {
        ConnectScheduler scheduler = mock(ConnectScheduler.class);
        AcceptingChannel<StreamConnection> channel = mock(AcceptingChannel.class);
        StreamConnection connection = mock(StreamConnection.class);
        when(channel.accept()).thenReturn(connection);
        when(connection.getPeerAddress()).thenReturn(new InetSocketAddress("127.0.0.1", 9030));
        when(scheduler.getNextConnectionId()).thenThrow(
                new ConnectScheduler.ConnectionIdExhaustedException("no connection ID"));

        new AcceptListener(scheduler).handleEvent(channel);

        verify(connection).close();
        verify(channel, never()).getWorker();
        verify(scheduler, never()).registerConnection(any());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testOutOfMemoryInAcceptPathClosesConnectionAndDoesNotPropagate() throws Exception {
        ConnectScheduler scheduler = mock(ConnectScheduler.class);
        AcceptingChannel<StreamConnection> channel = mock(AcceptingChannel.class);
        StreamConnection connection = mock(StreamConnection.class);
        when(channel.accept()).thenReturn(connection);
        when(connection.getPeerAddress()).thenReturn(new InetSocketAddress("127.0.0.1", 9030));
        when(scheduler.getNextConnectionId()).thenThrow(new OutOfMemoryError("injected"));

        Assertions.assertDoesNotThrow(() -> new AcceptListener(scheduler).handleEvent(channel));

        verify(connection).close();
        verify(channel, never()).getWorker();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testOutOfMemoryInWorkerExecuteClosesConnectionAndDoesNotPropagate() throws Exception {
        ConnectScheduler scheduler = mock(ConnectScheduler.class);
        AcceptingChannel<StreamConnection> channel = mock(AcceptingChannel.class);
        StreamConnection connection = mock(StreamConnection.class);
        XnioWorker worker = mock(XnioWorker.class);
        when(channel.accept()).thenReturn(connection);
        when(connection.getPeerAddress()).thenReturn(new InetSocketAddress("127.0.0.1", 9030));
        when(scheduler.getNextConnectionId()).thenReturn(1);
        when(channel.getWorker()).thenReturn(worker);
        doThrow(new OutOfMemoryError("injected")).when(worker).execute(any(Runnable.class));

        Assertions.assertDoesNotThrow(() -> new AcceptListener(scheduler).handleEvent(channel));

        verify(connection).close();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testRuntimeExceptionBeforeContextCreationClosesConnectionSafely() throws Exception {
        ConnectScheduler scheduler = mock(ConnectScheduler.class);
        AcceptingChannel<StreamConnection> channel = mock(AcceptingChannel.class);
        StreamConnection connection = mock(StreamConnection.class);
        when(channel.accept()).thenReturn(connection);
        when(connection.getPeerAddress()).thenThrow(new RuntimeException("peer boom"));
        doThrow(new IOException("close boom")).when(connection).close();

        Assertions.assertDoesNotThrow(() -> new AcceptListener(scheduler).handleEvent(channel));

        verify(connection).close();
        Assertions.assertNull(ConnectContext.get());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testWorkerTaskErrorCleansUpContextWithoutPropagating() throws Exception {
        ConnectScheduler scheduler = mock(ConnectScheduler.class);
        AcceptingChannel<StreamConnection> channel = mock(AcceptingChannel.class);
        StreamConnection connection = mock(StreamConnection.class);
        XnioWorker worker = mock(XnioWorker.class);
        when(channel.accept()).thenReturn(connection);
        when(connection.getPeerAddress()).thenReturn(new InetSocketAddress("127.0.0.1", 9030));
        when(scheduler.getNextConnectionId()).thenReturn(1);
        when(channel.getWorker()).thenReturn(worker);
        when(connection.getSinkChannel()).thenThrow(new RuntimeException("sink boom"));

        new AcceptListener(scheduler).handleEvent(channel);

        ArgumentCaptor<Runnable> taskCaptor = ArgumentCaptor.forClass(Runnable.class);
        verify(worker).execute(taskCaptor.capture());

        Assertions.assertDoesNotThrow(() -> taskCaptor.getValue().run());
        verify(connection).close();
        Assertions.assertNull(ConnectContext.get());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testAcceptIOExceptionDoesNotPropagateOrScheduleWorker() throws Exception {
        ConnectScheduler scheduler = mock(ConnectScheduler.class);
        AcceptingChannel<StreamConnection> channel = mock(AcceptingChannel.class);
        when(channel.accept()).thenThrow(new IOException("accept boom"));

        Assertions.assertDoesNotThrow(() -> new AcceptListener(scheduler).handleEvent(channel));

        verify(channel, never()).getWorker();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testWorkerTaskErrorIgnoresCleanupFailureAndRemovesThreadLocal() throws Exception {
        ConnectScheduler scheduler = mock(ConnectScheduler.class);
        AcceptingChannel<StreamConnection> channel = mock(AcceptingChannel.class);
        StreamConnection connection = mock(StreamConnection.class);
        XnioWorker worker = mock(XnioWorker.class);
        when(channel.accept()).thenReturn(connection);
        when(connection.getPeerAddress()).thenReturn(new InetSocketAddress("127.0.0.1", 9030));
        when(scheduler.getNextConnectionId()).thenReturn(1);
        when(channel.getWorker()).thenReturn(worker);
        when(connection.getSinkChannel()).thenThrow(new OutOfMemoryError("sink oom"));
        doThrow(new IOException("close boom")).when(connection).close();

        new AcceptListener(scheduler).handleEvent(channel);

        ArgumentCaptor<Runnable> taskCaptor = ArgumentCaptor.forClass(Runnable.class);
        verify(worker).execute(taskCaptor.capture());

        Assertions.assertDoesNotThrow(() -> taskCaptor.getValue().run());
        verify(connection).close();
        Assertions.assertNull(ConnectContext.get());
    }

    // Expected values come from issue 83622: a login name can match an account with a different name
    // (user part of 'app_user' is a LIKE pattern, so "app-user" matches it). The per-user count is taken under
    // the login name before authentication, so it has to move to the matched account name once
    // authentication succeeds. Otherwise closing the connection decrements the account name, and the
    // login name's count is never released.
    @Test
    public void testConnectionCountReleasedWhenMatchedAccountNameDiffers() throws Exception {
        ConnectScheduler scheduler = newScheduler();
        loginAndClose(scheduler, 1000L, connection -> {
            Assertions.assertEquals(1, scheduler.getConnectionNum());
            AtomicInteger accountCount = scheduler.getUserConnectionMap().get("app_user");
            Assertions.assertNotNull(accountCount);
            Assertions.assertEquals(1, accountCount.get());
            Assertions.assertNull(scheduler.getUserConnectionMap().get("app-user"));
        });

        Assertions.assertEquals(0, scheduler.getConnectionNum());
        Assertions.assertTrue(scheduler.getUserConnectionMap().isEmpty(),
                "connection count leaked: " + scheduler.getUserConnectionMap());
    }

    // Same issue: the limit of the matched account (max_user_connections = 0 here) must apply to the login,
    // and the count taken under the login name must still be released when the rejected connection closes.
    @Test
    public void testLoginRejectedByMatchedAccountLimitReleasesCount() throws Exception {
        ConnectScheduler scheduler = newScheduler();
        loginAndClose(scheduler, 0L, connection -> {
            Assertions.assertEquals(1, scheduler.getUserConnectionMap().get("app-user").get());

            ArgumentCaptor<ConnectContext> ctxCaptor = ArgumentCaptor.forClass(ConnectContext.class);
            verify(scheduler).registerConnection(ctxCaptor.capture());
            ConnectContext ctx = ctxCaptor.getValue();
            Assertions.assertEquals("app-user", ctx.getQualifiedUser());
            Assertions.assertEquals(ErrorCode.ERR_TOO_MANY_USER_CONNECTIONS, ctx.getState().getErrorCode());
            Assertions.assertTrue(
                    ctx.getState().getErrorMessage().startsWith("Reach user-level(qualifiedUser: app_user"),
                    ctx.getState().getErrorMessage());
        });

        Assertions.assertEquals(0, scheduler.getConnectionNum());
        Assertions.assertTrue(scheduler.getUserConnectionMap().isEmpty(),
                "connection count leaked: " + scheduler.getUserConnectionMap());
    }

    // Expected behavior from issue 83622 / PR 85420 review: if a registered connection is closed and
    // unregistered while MysqlProto.authenticate is in flight (before qualifiedUser is rewritten) and
    // authentication later returns OK, onUserChanged must skip the transfer so no orphaned count is
    // created for the matched account, and AcceptListener must neither send OK nor accept queries.
    @Test
    public void testConcurrentCloseBeforeUserRewriteDuringAuthenticateSkipsTransfer() throws Exception {
        ConnectScheduler scheduler = newScheduler();
        AtomicReference<ConnectContext> capturedCtx = new AtomicReference<>();
        runAccept(scheduler, 1000L, 0, (ctx, closeConnection) -> {
            capturedCtx.set(ctx);
            closeConnection.run();
            ctx.setQualifiedUser("app_user");
            return NegotiateState.OK;
        }, (connection, sourceChannel, closeConnection) -> {
            verify(sourceChannel, never()).resumeReads();
            Assertions.assertNotEquals(ErrorCode.ERR_TOO_MANY_USER_CONNECTIONS,
                    capturedCtx.get().getState().getErrorCode());
        });

        Assertions.assertEquals(0, scheduler.getConnectionNum());
        Assertions.assertTrue(scheduler.getUserConnectionMap().isEmpty(),
                "connection count leaked: " + scheduler.getUserConnectionMap());
    }

    // Same race when the concurrent close happens after authenticate has already rewritten
    // context.getQualifiedUser() to the matched account but before onUserChanged() runs:
    // unregisterConnection must decrement the login-name bucket it originally counted, not a sibling
    // session of the matched account, and onUserChanged must then skip incrementing the matched account.
    @Test
    public void testConcurrentCloseAfterUserRewriteDuringAuthenticateReleasesLoginUser() throws Exception {
        ConnectScheduler scheduler = newScheduler();
        ConnectContext sibling = registerExistingAccountSession(scheduler, 2, "app_user");
        try {
            AtomicReference<ConnectContext> capturedCtx = new AtomicReference<>();
            runAccept(scheduler, 1000L, 0, (ctx, closeConnection) -> {
                capturedCtx.set(ctx);
                ctx.setQualifiedUser("app_user");
                closeConnection.run();
                return NegotiateState.OK;
            }, (connection, sourceChannel, closeConnection) -> {
                verify(sourceChannel, never()).resumeReads();
                Assertions.assertNotEquals(ErrorCode.ERR_TOO_MANY_USER_CONNECTIONS,
                        capturedCtx.get().getState().getErrorCode());
            });

            Assertions.assertEquals(1, scheduler.getConnectionNum());
            Assertions.assertNull(scheduler.getUserConnectionMap().get("app-user"),
                    "login user count leaked: " + scheduler.getUserConnectionMap());
            AtomicInteger accountCount = scheduler.getUserConnectionMap().get("app_user");
            Assertions.assertNotNull(accountCount);
            Assertions.assertEquals(1, accountCount.get());
        } finally {
            scheduler.unregisterConnection(sibling);
        }

        Assertions.assertEquals(0, scheduler.getConnectionNum());
        Assertions.assertTrue(scheduler.getUserConnectionMap().isEmpty());
    }

    // Expected behavior from issue 83622: if MysqlProto.authenticate rewrites qualifiedUser to the matched
    // account and then fails (for example ERR_GROUP_ACCESS_DENY or SET_DATABASE_FAILED), closing the
    // connection must still release the login-name count instead of decrementing the matched account.
    @Test
    public void testAuthFailureAfterUserRewriteReleasesLoginUser() throws Exception {
        ConnectScheduler scheduler = newScheduler();
        ConnectContext sibling = registerExistingAccountSession(scheduler, 2, "app_user");
        try {
            runAccept(scheduler, 1000L, 0, (ctx, closeConnection) -> {
                ctx.setQualifiedUser("app_user");
                return NegotiateState.SET_DATABASE_FAILED;
            }, (connection, sourceChannel, closeConnection) -> {
                verify(sourceChannel, never()).resumeReads();
                closeConnection.run();
            });

            Assertions.assertEquals(1, scheduler.getConnectionNum());
            Assertions.assertNull(scheduler.getUserConnectionMap().get("app-user"),
                    "login user count leaked: " + scheduler.getUserConnectionMap());
            AtomicInteger accountCount = scheduler.getUserConnectionMap().get("app_user");
            Assertions.assertNotNull(accountCount);
            Assertions.assertEquals(1, accountCount.get());
        } finally {
            scheduler.unregisterConnection(sibling);
        }

        Assertions.assertEquals(0, scheduler.getConnectionNum());
        Assertions.assertTrue(scheduler.getUserConnectionMap().isEmpty());
    }

    private static ConnectContext registerExistingAccountSession(ConnectScheduler scheduler, int connId, String user) {
        GlobalStateMgr globalStateMgr = mock(GlobalStateMgr.class);
        AuthenticationMgr authenticationMgr = mock(AuthenticationMgr.class);
        when(globalStateMgr.getAuthenticationMgr()).thenReturn(authenticationMgr);
        when(authenticationMgr.getMaxConn(any())).thenReturn(1000L);
        when(globalStateMgr.getTemporaryTableMgr()).thenReturn(mock(TemporaryTableMgr.class));

        ConnectContext existing = new ConnectContext();
        existing.setGlobalStateMgr(globalStateMgr);
        existing.setConnectionId(connId);
        existing.setQualifiedUser(user);
        Assertions.assertTrue(scheduler.registerConnection(existing).first);
        return existing;
    }

    // The real scheduler does the counting; only the FE-id based connection id needs a stand-in.
    private static ConnectScheduler newScheduler() throws Exception {
        ConnectScheduler scheduler = spy(new ConnectScheduler(10));
        doReturn(1).when(scheduler).getNextConnectionId();
        return scheduler;
    }

    @FunctionalInterface
    private interface PostAcceptAssertion {
        void accept(StreamConnection connection, ConduitStreamSourceChannel sourceChannel, Runnable closeConnection);
    }

    // Logs in as "app-user", authenticates as account "app_user" whose connection limit is accountMaxConn
    // (every other name gets 1000), runs the checks, then fires the close listener like a closed socket.
    private static void loginAndClose(ConnectScheduler scheduler, long accountMaxConn,
                                      Consumer<StreamConnection> checkBeforeClose) throws Exception {
        runAccept(scheduler, accountMaxConn, 1, (ctx, closeConnection) -> {
            ctx.setQualifiedUser("app_user");
            return NegotiateState.OK;
        }, (connection, sourceChannel, closeConnection) -> {
            checkBeforeClose.accept(connection);
            closeConnection.run();
        });
    }

    @SuppressWarnings("unchecked")
    private static void runAccept(ConnectScheduler scheduler, long accountMaxConn, int expectedResponsePackets,
                                  BiFunction<ConnectContext, Runnable, NegotiateState> authenticateAction,
                                  PostAcceptAssertion postAcceptAssertion) throws Exception {
        AcceptingChannel<StreamConnection> channel = mock(AcceptingChannel.class);
        StreamConnection connection = mock(StreamConnection.class);
        ConduitStreamSourceChannel sourceChannel = mock(ConduitStreamSourceChannel.class);
        XnioWorker worker = mock(XnioWorker.class);
        when(connection.getSourceChannel()).thenReturn(sourceChannel);
        when(channel.accept()).thenReturn(connection);
        when(channel.getWorker()).thenReturn(worker);
        when(connection.getPeerAddress()).thenReturn(new InetSocketAddress("127.0.0.1", 9030));
        AtomicReference<ChannelListener<StreamConnection>> registeredCloseListener = new AtomicReference<>();
        doAnswer(invocation -> {
            registeredCloseListener.set(invocation.getArgument(0));
            return null;
        }).when(connection).setCloseListener(any(ChannelListener.class));
        Runnable closeConnection = () -> {
            ChannelListener<StreamConnection> listener = registeredCloseListener.get();
            Assertions.assertNotNull(listener, "close listener was not registered");
            listener.handleEvent(connection);
        };
        doAnswer(invocation -> {
            ((Runnable) invocation.getArgument(0)).run();
            return null;
        }).when(worker).execute(any(Runnable.class));

        GlobalStateMgr globalStateMgr = mock(GlobalStateMgr.class);
        AuthenticationMgr authenticationMgr = mock(AuthenticationMgr.class);
        when(globalStateMgr.getAuthenticationMgr()).thenReturn(authenticationMgr);
        when(authenticationMgr.getMaxConn(any())).thenReturn(1000L);
        when(authenticationMgr.getMaxConn("app_user")).thenReturn(accountMaxConn);
        VariableMgr variableMgr = mock(VariableMgr.class);
        when(globalStateMgr.getVariableMgr()).thenReturn(variableMgr);
        when(variableMgr.newSessionVariable()).thenAnswer(invocation -> new SessionVariable());
        when(globalStateMgr.getTemporaryTableMgr()).thenReturn(mock(TemporaryTableMgr.class));

        MysqlAuthPacket authPacket = mock(MysqlAuthPacket.class);
        try (MockedStatic<GlobalStateMgr> mockedGlobalState = mockStatic(GlobalStateMgr.class);
                MockedStatic<MysqlProto> mockedProto = mockStatic(MysqlProto.class)) {
            mockedGlobalState.when(GlobalStateMgr::getCurrentState).thenReturn(globalStateMgr);
            mockedProto.when(() -> MysqlProto.negotiate(any(ConnectContext.class))).thenAnswer(invocation -> {
                ((ConnectContext) invocation.getArgument(0)).setQualifiedUser("app-user");
                return new MysqlProto.NegotiateResult(authPacket, NegotiateState.OK);
            });
            mockedProto.when(() -> MysqlProto.authenticate(any(ConnectContext.class), any())).thenAnswer(invocation -> {
                ConnectContext ctx = invocation.getArgument(0);
                NegotiateState state = authenticateAction.apply(ctx, closeConnection);
                return new MysqlProto.NegotiateResult(authPacket, state);
            });

            new AcceptListener(scheduler).handleEvent(channel);

            mockedProto.verify(() -> MysqlProto.sendResponsePacket(any()), times(expectedResponsePackets));

            postAcceptAssertion.accept(connection, sourceChannel, closeConnection);
        }
    }
}
