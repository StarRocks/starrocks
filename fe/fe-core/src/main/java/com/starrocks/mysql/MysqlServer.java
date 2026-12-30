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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/mysql/MysqlServer.java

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

import com.google.common.annotations.VisibleForTesting;
import com.starrocks.common.Config;
import com.starrocks.common.ThreadPoolManager;
import com.starrocks.common.util.NetUtils;
import com.starrocks.mysql.nio.AcceptListener;
import com.starrocks.qe.ConnectScheduler;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.xnio.OptionMap;
import org.xnio.Options;
import org.xnio.StarRocksThreadExitHook;
import org.xnio.StreamConnection;
import org.xnio.Xnio;
import org.xnio.XnioIoThread;
import org.xnio.XnioWorker;
import org.xnio.channels.AcceptingChannel;

import java.io.IOException;
import java.io.PrintStream;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.function.IntConsumer;

// MySQL protocol network service
public class MysqlServer {
    private static final Logger LOG = LogManager.getLogger(MysqlServer.class);
    private static final BiConsumer<Integer, Throwable> DEFAULT_FATAL_EXIT_HANDLER =
            (status, cause) -> defaultFatalExit(status, cause, System::exit, Runtime.getRuntime()::halt);

    private static final AtomicBoolean THREAD_EXIT_FAILURE_LOGGED = new AtomicBoolean(false);

    protected int port;
    protected volatile boolean running;
    private final AtomicBoolean fatalExitTriggered = new AtomicBoolean(false);
    private ConnectScheduler scheduler = null;
    private final ThreadGroup workerThreadGroup;
    private final BiConsumer<Integer, Throwable> fatalExitHandler;
    private final XnioWorker xnioWorker;

    private final AcceptListener acceptListener;

    private AcceptingChannel<StreamConnection> server;

    // default task service.
    private final ThreadPoolExecutor taskService = ThreadPoolManager
            .newDaemonCacheThreadPool(Config.max_mysql_service_task_threads_num, "starrocks-mysql-nio-pool", true,
                    this::closeThreadSelector);

    public MysqlServer(int port, ConnectScheduler connectScheduler) {
        this(port, connectScheduler, DEFAULT_FATAL_EXIT_HANDLER);
    }

    @VisibleForTesting
    MysqlServer(int port, ConnectScheduler connectScheduler, BiConsumer<Integer, Throwable> fatalExitHandler) {
        this.port = port;
        this.fatalExitHandler = fatalExitHandler == null ? DEFAULT_FATAL_EXIT_HANDLER : fatalExitHandler;
        this.workerThreadGroup = new ThreadGroup("starrocks-mysql-nio") {
            @Override
            public void uncaughtException(Thread t, Throwable e) {
                if (!(t instanceof XnioIoThread)) {
                    super.uncaughtException(t, e);
                    return;
                }
                handleFatalWorkerThreadError(t, e);
            }
        };
        this.xnioWorker = Xnio.getInstance().createWorkerBuilder()
                .setWorkerName("starrocks-mysql-nio")
                .setThreadGroup(workerThreadGroup)
                .setWorkerIoThreads(Config.mysql_service_io_threads_num)
                .setExternalExecutorService(taskService).build();
        // connectScheduler only used for idle check.
        this.acceptListener = new AcceptListener(connectScheduler);
    }

    // XNIO opens a selector (2 fds) for each thread that waits on a socket, and closes it at thread exit only for
    // threads it created itself. For the threads of taskService it would stay open until a GC.
    private void closeThreadSelector() {
        try {
            StarRocksThreadExitHook.run(xnioWorker.getXnio());
        } catch (Throwable e) {
            if (THREAD_EXIT_FAILURE_LOGGED.compareAndSet(false, true)) {
                LOG.error("Failed to close the XNIO selector of an exiting MySQL task thread. Its file descriptors "
                        + "stay open until a GC. Later failures are not logged", e);
            }
        }
    }

    @VisibleForTesting
    static void defaultFatalExit(int status, Throwable cause, IntConsumer exitAction, IntConsumer haltAction) {
        if (cause instanceof OutOfMemoryError) {
            // Avoid ShutdownHook allocations or blocking when the heap is exhausted.
            haltAction.accept(status);
            return;
        }
        try {
            exitAction.accept(status);
        } catch (Throwable ignored) {
            haltAction.accept(status);
        }
    }

    @VisibleForTesting
    static void writeFatalStderrFallback(Thread t, Throwable e, PrintStream err) {
        if (err == null) {
            return;
        }
        try {
            err.print("Fatal uncaught error in MySQL NIO thread ");
            err.print(t != null ? t.getName() : "unknown");
            err.println(", terminating FE");
            if (e != null) {
                e.printStackTrace(err);
            }
            err.flush();
        } catch (Throwable ignored) {
            // Best-effort stderr diagnostic; never block fail-fast exit.
        }
    }

    private void handleFatalWorkerThreadError(Thread t, Throwable e) {
        try {
            LOG.fatal("Fatal uncaught error in MySQL NIO thread {}, terminating FE", t.getName(), e);
        } catch (Throwable ignored) {
            // Do not let secondary OOM during logging skip fail-fast handling.
        }
        writeFatalStderrFallback(t, e, System.err);
        if (fatalExitTriggered.compareAndSet(false, true)) {
            try {
                fatalExitHandler.accept(-1, e);
            } catch (Throwable ignored) {
                if (fatalExitHandler == DEFAULT_FATAL_EXIT_HANDLER) {
                    Runtime.getRuntime().halt(-1);
                }
            }
        }
    }

    @VisibleForTesting
    ThreadGroup getWorkerThreadGroup() {
        return workerThreadGroup;
    }

    @VisibleForTesting
    XnioWorker getXnioWorker() {
        return xnioWorker;
    }

    @VisibleForTesting
    ThreadPoolExecutor getTaskService() {
        return taskService;
    }

    @VisibleForTesting
    void shutdownWorker() {
        xnioWorker.shutdown();
    }

    // start MySQL protocol service
    // return true if success, otherwise false
    public boolean start() {
        try {
            OptionMap optionMap = OptionMap.builder()
                    .set(Options.TCP_NODELAY, true)
                    .set(Options.BACKLOG, Config.mysql_nio_backlog_num)
                    .set(Options.KEEP_ALIVE, Config.mysql_service_nio_enable_keep_alive)
                    .getMap();

            server = xnioWorker.createStreamConnectionServer(NetUtils.getSockAddrBasedOnCurrIpVersion(port),
                    acceptListener,
                    optionMap);
            server.resumeAccepts();
            running = true;
            LOG.info("Open mysql server success on {}", port);
            return true;
        } catch (IOException e) {
            LOG.warn("Open MySQL network service failed.", e);
            return false;
        }
    }

    public void stop() {
        if (running) {
            running = false;
            // close server channel, make accept throw exception
            try {
                server.close();
            } catch (IOException e) {
                LOG.warn("close server channel failed.", e);
            }
        }
    }


    public ConnectScheduler getScheduler() {
        return scheduler;
    }

    public void setScheduler(ConnectScheduler scheduler) {
        this.scheduler = scheduler;
    }
}
