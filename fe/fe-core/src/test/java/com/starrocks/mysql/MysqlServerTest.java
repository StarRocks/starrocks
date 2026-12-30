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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/test/java/org/apache/doris/mysql/MysqlServerTest.java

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

package com.starrocks.mysql;

import com.starrocks.utframe.UtFrameUtils;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Appender;
import org.apache.logging.log4j.core.Logger;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.xnio.OptionMap;
import org.xnio.StarRocksThreadExitHook;
import org.xnio.StreamConnection;
import org.xnio.Xnio;
import org.xnio.XnioIoThread;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.lang.reflect.Field;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.channels.Selector;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class MysqlServerTest {

    @Test
    public void testBindFail() throws IOException {
        int port = UtFrameUtils.findValidPort();
        MysqlServer server = new MysqlServer(port, null);
        Assertions.assertTrue(server.start());
        MysqlServer server1 = new MysqlServer(port, null);
        Assertions.assertFalse(server1.start());

        server.stop();
        server.shutdownWorker();
        server1.shutdownWorker();
    }

    @Test
    public void testFatalWorkerThreadErrorTriggersExitOnce() {
        int port = UtFrameUtils.findValidPort();
        AtomicInteger exitCalls = new AtomicInteger(0);
        AtomicInteger exitStatus = new AtomicInteger(0);
        AtomicReference<Throwable> exitCause = new AtomicReference<>();

        MysqlServer server = new MysqlServer(port, null, (status, cause) -> {
            exitCalls.incrementAndGet();
            exitStatus.set(status);
            exitCause.set(cause);
        });
        try {
            Assertions.assertTrue(server.start());

            XnioIoThread ioThread = server.getXnioWorker().getIoThread(0);
            Assertions.assertSame(server.getWorkerThreadGroup(), ioThread.getThreadGroup());

            Thread[] groupThreads = new Thread[server.getWorkerThreadGroup().activeCount() + 8];
            int count = server.getWorkerThreadGroup().enumerate(groupThreads);
            boolean hasAcceptThread = false;
            for (int i = 0; i < count; i++) {
                if (groupThreads[i] != null && groupThreads[i].getName().contains("Accept")) {
                    hasAcceptThread = true;
                    break;
                }
            }
            Assertions.assertTrue(hasAcceptThread, "Accept thread should belong to MysqlServer worker thread group");

            // Non-XNIO threads in the group should not trigger fail-fast exit.
            Thread nonXnioThread = new Thread(server.getWorkerThreadGroup(), "non-xnio");
            server.getWorkerThreadGroup().uncaughtException(nonXnioThread, new RuntimeException("ignored"));
            Assertions.assertEquals(0, exitCalls.get());

            OutOfMemoryError oom = new OutOfMemoryError("injected");
            server.getWorkerThreadGroup().uncaughtException(ioThread, oom);

            Assertions.assertEquals(1, exitCalls.get());
            Assertions.assertEquals(-1, exitStatus.get());
            Assertions.assertSame(oom, exitCause.get());

            // Subsequent uncaught errors do not trigger duplicate exit calls.
            server.getWorkerThreadGroup().uncaughtException(ioThread, new OutOfMemoryError("second"));
            Assertions.assertEquals(1, exitCalls.get());
        } finally {
            server.stop();
            server.shutdownWorker();
        }
    }

    @Test
    public void testDefaultFatalExitHaltsOnOomAndExitsOrFallsBackOtherwise() {
        AtomicInteger exitCalls = new AtomicInteger(0);
        AtomicInteger exitStatus = new AtomicInteger(0);
        AtomicInteger haltCalls = new AtomicInteger(0);
        AtomicInteger haltStatus = new AtomicInteger(0);

        MysqlServer.defaultFatalExit(-1, new OutOfMemoryError("oom"),
                status -> {
                    exitCalls.incrementAndGet();
                    exitStatus.set(status);
                },
                status -> {
                    haltCalls.incrementAndGet();
                    haltStatus.set(status);
                });
        Assertions.assertEquals(0, exitCalls.get());
        Assertions.assertEquals(1, haltCalls.get());
        Assertions.assertEquals(-1, haltStatus.get());

        exitCalls.set(0);
        exitStatus.set(0);
        haltCalls.set(0);
        haltStatus.set(0);
        MysqlServer.defaultFatalExit(-2, new AssertionError("non-oom"),
                status -> {
                    exitCalls.incrementAndGet();
                    exitStatus.set(status);
                },
                status -> {
                    haltCalls.incrementAndGet();
                    haltStatus.set(status);
                });
        Assertions.assertEquals(1, exitCalls.get());
        Assertions.assertEquals(-2, exitStatus.get());
        Assertions.assertEquals(0, haltCalls.get());

        haltCalls.set(0);
        haltStatus.set(0);
        MysqlServer.defaultFatalExit(-3, new AssertionError("exit fails"),
                status -> {
                    throw new SecurityException("blocked");
                },
                status -> {
                    haltCalls.incrementAndGet();
                    haltStatus.set(status);
                });
        Assertions.assertEquals(1, haltCalls.get());
        Assertions.assertEquals(-3, haltStatus.get());
    }

    @Test
    public void testFatalWorkerThreadErrorSwallowsCustomExitHandlerException() {
        int port = UtFrameUtils.findValidPort();
        AtomicInteger exitCalls = new AtomicInteger(0);
        MysqlServer server = new MysqlServer(port, null, (status, cause) -> {
            exitCalls.incrementAndGet();
            throw new RuntimeException("exit handler boom");
        });
        try {
            Assertions.assertTrue(server.start());
            XnioIoThread ioThread = server.getXnioWorker().getIoThread(0);
            Assertions.assertDoesNotThrow(() -> server.getWorkerThreadGroup()
                    .uncaughtException(ioThread, new OutOfMemoryError("injected")));
            Assertions.assertEquals(1, exitCalls.get());
        } finally {
            server.stop();
            server.shutdownWorker();
        }
    }

    @Test
    public void testWriteFatalStderrFallbackWritesDiagnosticsAndSwallowsErrors() {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        PrintStream ps = new PrintStream(out, true, StandardCharsets.UTF_8);
        MysqlServer.writeFatalStderrFallback(
                new Thread("starrocks-mysql-nio Accept"), new OutOfMemoryError("heap"), ps);

        String text = out.toString(StandardCharsets.UTF_8);
        Assertions.assertTrue(text.contains("starrocks-mysql-nio Accept"));
        Assertions.assertTrue(text.contains("OutOfMemoryError"));
        Assertions.assertTrue(text.contains("heap"));

        Assertions.assertDoesNotThrow(() -> MysqlServer.writeFatalStderrFallback(null, null, null));
    }

    @Test
    public void testExitedTaskThreadsCloseTheirSelectors() throws Exception {
        int numThreads = 4;
        MysqlServer server = new MysqlServer(0, null);
        ThreadPoolExecutor pool = server.getTaskService();
        Xnio xnio = server.getXnioWorker().getXnio();
        Field threadLocalField = xnio.getClass().getDeclaredField("selectorThreadLocal");
        threadLocalField.setAccessible(true);
        ThreadLocal<?> selectorThreadLocal = (ThreadLocal<?>) threadLocalField.get(xnio);

        // Keep the holders reachable: once a holder is garbage, its finalizer closes the selector as well.
        List<Object> holders = new CopyOnWriteArrayList<>();
        List<Thread> threads = new CopyOnWriteArrayList<>();
        CyclicBarrier allThreadsBusy = new CyclicBarrier(numThreads);
        try (ServerSocket peer = new ServerSocket(0, numThreads, InetAddress.getLoopbackAddress())) {
            List<Future<?>> tasks = new ArrayList<>();
            for (int i = 0; i < numThreads; i++) {
                tasks.add(pool.submit(() -> {
                    allThreadsBusy.await(30, TimeUnit.SECONDS);
                    try (StreamConnection connection = server.getXnioWorker()
                            .openStreamConnection(peer.getLocalSocketAddress(), null, OptionMap.EMPTY).get()) {
                        // The peer sends nothing, so the thread waits on its selector.
                        connection.getSourceChannel().awaitReadable(10, TimeUnit.MILLISECONDS);
                    }
                    holders.add(selectorThreadLocal.get());
                    threads.add(Thread.currentThread());
                    return null;
                }));
            }
            for (Future<?> task : tasks) {
                task.get(60, TimeUnit.SECONDS);
            }
            Assertions.assertEquals(numThreads, holders.size());
            Assertions.assertEquals(numThreads, openSelectors(holders));

            pool.setKeepAliveTime(10, TimeUnit.MILLISECONDS);
            // Join the threads: the pool stops counting a thread before the thread runs its exit action.
            for (Thread thread : threads) {
                thread.join(30_000);
                Assertions.assertFalse(thread.isAlive());
            }
            Assertions.assertEquals(0, openSelectors(holders));
        } finally {
            server.shutdownWorker();
            pool.shutdownNow();
        }
    }

    private static int openSelectors(List<Object> holders) throws ReflectiveOperationException {
        int open = 0;
        for (Object holder : holders) {
            Field selectorField = holder.getClass().getDeclaredField("selector");
            selectorField.setAccessible(true);
            if (((Selector) selectorField.get(holder)).isOpen()) {
                open++;
            }
        }
        return open;
    }

    @Test
    public void testThreadExitHookFailureIsLoggedOnce() {
        MysqlServer server = new MysqlServer(0, null);
        Appender appender = Mockito.mock(Appender.class);
        Mockito.when(appender.getName()).thenReturn("thread-exit-hook-test");
        Mockito.when(appender.isStarted()).thenReturn(true);
        Logger logger = (Logger) LogManager.getLogger(MysqlServer.class);
        logger.addAppender(appender);
        try (MockedStatic<StarRocksThreadExitHook> hook = Mockito.mockStatic(StarRocksThreadExitHook.class)) {
            hook.when(() -> StarRocksThreadExitHook.run(Mockito.any())).thenThrow(new IllegalAccessError("injected"));
            // run() executes the thread's body here, on the only thread that sees the static mock.
            server.getTaskService().getThreadFactory().newThread(() -> { }).run();
            server.getTaskService().getThreadFactory().newThread(() -> { }).run();

            hook.verify(() -> StarRocksThreadExitHook.run(Mockito.any()), Mockito.times(2));
            Mockito.verify(appender, Mockito.times(1))
                    .append(Mockito.argThat(event -> event.getLevel() == Level.ERROR));
        } finally {
            logger.removeAppender(appender);
            server.shutdownWorker();
        }
    }
}
