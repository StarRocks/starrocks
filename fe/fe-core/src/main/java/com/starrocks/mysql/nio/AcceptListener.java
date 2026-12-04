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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/mysql/nio/AcceptListener.java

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

package com.starrocks.mysql.nio;

import com.starrocks.common.Pair;
import com.starrocks.common.util.LogUtil;
import com.starrocks.mysql.MysqlProto;
import com.starrocks.mysql.NegotiateState;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.ConnectProcessor;
import com.starrocks.qe.ConnectScheduler;
import com.starrocks.server.GlobalStateMgr;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.xnio.ChannelListener;
import org.xnio.StreamConnection;
import org.xnio.channels.AcceptingChannel;

import java.io.IOException;
import java.net.SocketAddress;

/**
 * listener for accept mysql connections.
 */
public class AcceptListener implements ChannelListener<AcceptingChannel<StreamConnection>> {
    private static final Logger LOG = LogManager.getLogger(AcceptListener.class);
    private final ConnectScheduler connectScheduler;

    public AcceptListener(ConnectScheduler connectScheduler) {
        this.connectScheduler = connectScheduler;
    }

    @Override
    public void handleEvent(AcceptingChannel<StreamConnection> channel) {
        StreamConnection connection = null;
        ConnectContext context = null;
        try {
            connection = channel.accept();
            if (connection == null) {
                return;
            }
            // connection has been established, so need to call context.cleanup()
            // if exception happens.
            context = new ConnectContext(connection);
            context.setGlobalStateMgr(GlobalStateMgr.getCurrentState());
            try {
                context.setConnectionId(connectScheduler.getNextConnectionId());
            } catch (ConnectScheduler.ConnectionIdExhaustedException e) {
                LOG.warn("Reject connection because no connection ID is available. remote={}",
                        connection.getPeerAddress(), e);
                context.cleanup();
                return;
            }
            context.resetConnectionStartTime();
            int connectionId = context.getConnectionId();
            SocketAddress remoteAddr = connection.getPeerAddress();
            LOG.info("Connection established. remote={}, connectionId={}", remoteAddr, connectionId);

            final StreamConnection acceptedConnection = connection;
            final ConnectContext acceptedContext = context;
            try {
                channel.getWorker().execute(() -> {
                    MysqlProto.NegotiateResult result = null;
                    try {
                        // Set thread local info
                        acceptedContext.setThreadLocalInfo();
                        LOG.info("Connection scheduled to worker thread {}. remote={}, connectionId={}",
                                Thread.currentThread().getId(), remoteAddr, connectionId);

                        // authenticate check failed.
                        result = MysqlProto.negotiate(acceptedContext);
                        if (result.state() != NegotiateState.OK) {
                            throw new AfterConnectedException(result.state().getMsg());
                        }
                        Pair<Boolean, String> registerResult = connectScheduler.registerConnection(acceptedContext);
                        if (registerResult.first) {
                            acceptedConnection.setCloseListener(
                                    streamConnection -> connectScheduler.unregisterConnection(acceptedContext));
                        } else {
                            acceptedContext.getState().setError(registerResult.second);
                            MysqlProto.sendResponsePacket(acceptedContext);
                            throw new AfterConnectedException(registerResult.second);
                        }

                        result = MysqlProto.authenticate(acceptedContext, result.authPacket());
                        if (result.state() != NegotiateState.OK) {
                            throw new AfterConnectedException(result.state().getMsg());
                        }

<<<<<<< HEAD
                        MysqlProto.sendResponsePacket(context);
=======
                        MysqlProto.sendResponsePacket(acceptedContext);
                        // the auth OK goes out uncompressed, everything after it is compressed
                        acceptedContext.getMysqlChannel().startCompression();
>>>>>>> 25fc31c ([BugFix] Prevent FE zombie state when MySQL NIO threads exit on OOM (#85297))

                        acceptedContext.setStartTime();
                        ConnectProcessor processor = new ConnectProcessor(acceptedContext);
                        acceptedContext.startAcceptQuery(processor);
                    } catch (AfterConnectedException e) {
                        // do not need to print log for this kind of exception.
                        // just clean up the context;
                        acceptedContext.cleanup();
                        acceptedContext.getState().setError(e.getMessage());
                    } catch (Throwable e) {
                        logAcceptFailureSafely(e);
                        try {
                            acceptedContext.cleanup();
                        } catch (Throwable ignored) {
                            // Best-effort cleanup on OOM/error path.
                        }
                        try {
                            acceptedContext.getState().setError(e.getMessage());
                        } catch (Throwable ignored) {
                            // Best-effort state update on OOM/error path.
                        }
                    } finally {
                        try {
                            // Ignore the NegotiateState.READ_FIRST_AUTH_PKG_FAILED connections,
                            // because this maybe caused by port probe.
                            if (result != null && result.state() != NegotiateState.READ_FIRST_AUTH_PKG_FAILED) {
                                LogUtil.logConnectionInfoToAuditLogAndQueryQueue(acceptedContext, result.authPacket());
                            }
                        } finally {
                            ConnectContext.remove();
                        }
                    }
                });
            } catch (Throwable e) {
                cleanupAfterAcceptFailure(acceptedConnection, acceptedContext, e);
            }
        } catch (IOException e) {
            try {
                LOG.warn("Connection accept failed.", e);
            } catch (OutOfMemoryError ignored) {
                // Keep the XNIO I/O thread alive when logging itself runs out of heap.
            }
        } catch (Throwable e) {
            cleanupAfterAcceptFailure(connection, context, e);
        }
    }

    private static void logAcceptFailureSafely(Throwable e) {
        try {
            if (e instanceof Error) {
                LOG.error("connect processor exception because ", e);
            } else {
                // should be unexpected exception, so print warn log
                LOG.warn("connect processor exception because ", e);
            }
        } catch (OutOfMemoryError ignored) {
            // Keep the thread alive when logging itself runs out of heap.
        }
    }

    private void cleanupAfterAcceptFailure(StreamConnection connection, ConnectContext context, Throwable e) {
        logAcceptFailureSafely(e);
        try {
            if (context != null) {
                context.cleanup();
            } else if (connection != null) {
                connection.close();
            }
        } catch (Throwable ignored) {
            // Best-effort cleanup on OOM/error path.
        }
        try {
            ConnectContext.remove();
        } catch (Throwable ignored) {
            // Best-effort thread-local cleanup.
        }
    }

    // this exception is only used for some expected exception after connection established.
    // so that we can catch these kind of exceptions and close the channel without printing warning logs.
    private static class AfterConnectedException extends Exception {
        public AfterConnectedException(String msg) {
            super(msg);
        }
    }
}
