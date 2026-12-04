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
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.xnio.XnioIoThread;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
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
}
