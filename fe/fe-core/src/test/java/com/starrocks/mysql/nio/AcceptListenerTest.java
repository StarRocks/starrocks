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

import java.net.InetSocketAddress;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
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
            Assertions.assertEquals(ErrorCode.ERR_TOO_MANY_USER_CONNECTIONS, ctx.getState().getErrorCode());
            Assertions.assertTrue(
                    ctx.getState().getErrorMessage().startsWith("Reach user-level(qualifiedUser: app_user"),
                    ctx.getState().getErrorMessage());
        });

        Assertions.assertEquals(0, scheduler.getConnectionNum());
        Assertions.assertNull(scheduler.getUserConnectionMap().get("app-user"),
                "connection count leaked: " + scheduler.getUserConnectionMap());
    }

    // The real scheduler does the counting; only the FE-id based connection id needs a stand-in.
    private static ConnectScheduler newScheduler() throws Exception {
        ConnectScheduler scheduler = spy(new ConnectScheduler(10));
        doReturn(1).when(scheduler).getNextConnectionId();
        return scheduler;
    }

    // Logs in as "app-user", authenticates as account "app_user" whose connection limit is accountMaxConn
    // (every other name gets 1000), runs the checks, then fires the close listener like a closed socket.
    @SuppressWarnings("unchecked")
    private static void loginAndClose(ConnectScheduler scheduler, long accountMaxConn,
                                      Consumer<StreamConnection> checkBeforeClose) throws Exception {
        AcceptingChannel<StreamConnection> channel = mock(AcceptingChannel.class);
        StreamConnection connection = mock(StreamConnection.class);
        XnioWorker worker = mock(XnioWorker.class);
        when(connection.getSourceChannel()).thenReturn(mock(ConduitStreamSourceChannel.class));
        when(channel.accept()).thenReturn(connection);
        when(channel.getWorker()).thenReturn(worker);
        when(connection.getPeerAddress()).thenReturn(new InetSocketAddress("127.0.0.1", 9030));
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
                ((ConnectContext) invocation.getArgument(0)).setQualifiedUser("app_user");
                return new MysqlProto.NegotiateResult(authPacket, NegotiateState.OK);
            });

            new AcceptListener(scheduler).handleEvent(channel);

            // Both the success path and the reject path send exactly one response packet
            // (OK after a moved count, or the error packet when the account is at its limit).
            mockedProto.verify(() -> MysqlProto.sendResponsePacket(any()), times(1));

            checkBeforeClose.accept(connection);

            ArgumentCaptor<ChannelListener<StreamConnection>> closeListener =
                    ArgumentCaptor.forClass(ChannelListener.class);
            verify(connection).setCloseListener(closeListener.capture());
            closeListener.getValue().handleEvent(connection);
        }
    }
}
