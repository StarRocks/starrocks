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

import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.ConnectScheduler;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.xnio.StreamConnection;
import org.xnio.XnioWorker;
import org.xnio.channels.AcceptingChannel;

import java.io.IOException;
import java.net.InetSocketAddress;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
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
}
