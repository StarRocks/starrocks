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

import com.starrocks.common.Config;
import com.starrocks.metric.MetricRepo;
import com.starrocks.service.ExecuteEnv;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.xnio.XnioIoThread;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class MysqlServerTest {
    private final boolean savedExitOnFatalError = Config.mysql_server_exit_on_fatal_error;
    private static boolean savedEnableMetricCalculator;

    @BeforeAll
    public static void initMetrics() {
        savedEnableMetricCalculator = Config.enable_metric_calculator;
        Config.enable_metric_calculator = false;
        try {
            MetricRepo.init();
        } finally {
            Config.enable_metric_calculator = savedEnableMetricCalculator;
        }
    }

    @AfterEach
    public void tearDown() {
        Config.mysql_server_exit_on_fatal_error = savedExitOnFatalError;
        ExecuteEnv.getInstance().setMysqlServer(null);
    }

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
    public void testFatalWorkerThreadErrorMarksUnhealthyAndTriggersExit() {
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
            Assertions.assertTrue(server.isHealthy());

            ExecuteEnv.getInstance().setMysqlServer(server);
            Assertions.assertSame(server, ExecuteEnv.getInstance().getMysqlServer());
            Assertions.assertTrue(ExecuteEnv.getInstance().isMysqlServerHealthy());
            Assertions.assertEquals(1, MetricRepo.GAUGE_MYSQL_SERVER_HEALTHY.getValue());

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

            // Non-XNIO threads in the group should not mark the MySQL server unhealthy.
            Thread nonXnioThread = new Thread(server.getWorkerThreadGroup(), "non-xnio");
            server.getWorkerThreadGroup().uncaughtException(nonXnioThread, new RuntimeException("ignored"));
            Assertions.assertTrue(server.isHealthy());
            Assertions.assertEquals(0, exitCalls.get());

            Config.mysql_server_exit_on_fatal_error = true;
            OutOfMemoryError oom = new OutOfMemoryError("injected");
            server.getWorkerThreadGroup().uncaughtException(ioThread, oom);

            Assertions.assertFalse(server.isHealthy());
            Assertions.assertFalse(ExecuteEnv.getInstance().isMysqlServerHealthy());
            Assertions.assertEquals(0, MetricRepo.GAUGE_MYSQL_SERVER_HEALTHY.getValue());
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
    public void testFatalWorkerThreadErrorRespectsExitDisabledConfig() {
        Config.mysql_server_exit_on_fatal_error = false;
        int port = UtFrameUtils.findValidPort();
        AtomicInteger exitCalls = new AtomicInteger(0);

        MysqlServer server = new MysqlServer(port, null, (status, cause) -> exitCalls.incrementAndGet());
        try {
            Assertions.assertTrue(server.start());
            ExecuteEnv.getInstance().setMysqlServer(server);

            XnioIoThread ioThread = server.getXnioWorker().getIoThread(0);
            server.getWorkerThreadGroup().uncaughtException(ioThread, new OutOfMemoryError("injected"));

            Assertions.assertFalse(server.isHealthy());
            Assertions.assertFalse(ExecuteEnv.getInstance().isMysqlServerHealthy());
            Assertions.assertEquals(0, exitCalls.get());

            // Enabling fail-fast later must still allow a subsequent fatal error to trigger exit once.
            Config.mysql_server_exit_on_fatal_error = true;
            server.getWorkerThreadGroup().uncaughtException(ioThread, new OutOfMemoryError("second"));
            Assertions.assertEquals(1, exitCalls.get());

            server.getWorkerThreadGroup().uncaughtException(ioThread, new OutOfMemoryError("third"));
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
        Config.mysql_server_exit_on_fatal_error = true;
        int port = UtFrameUtils.findValidPort();
        MysqlServer server = new MysqlServer(port, null, (status, cause) -> {
            throw new RuntimeException("exit handler boom");
        });
        try {
            Assertions.assertTrue(server.start());
            XnioIoThread ioThread = server.getXnioWorker().getIoThread(0);
            Assertions.assertDoesNotThrow(() -> server.getWorkerThreadGroup()
                    .uncaughtException(ioThread, new OutOfMemoryError("injected")));
            Assertions.assertFalse(server.isHealthy());
        } finally {
            server.stop();
            server.shutdownWorker();
        }
    }
}
