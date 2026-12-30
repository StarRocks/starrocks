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

import com.starrocks.common.Config;
import com.starrocks.common.util.SqlUtils;
import com.starrocks.mysql.MysqlCompressedPacketDecoder;
import com.starrocks.mysql.MysqlCompression;
import com.starrocks.mysql.MysqlPackageDecoder;
import com.starrocks.mysql.RequestPackage;
import com.starrocks.mysql.ssl.SSLDecoder;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.ConnectProcessor;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.rpc.RpcException;
import com.starrocks.server.GracefulExitFlag;
import com.starrocks.sql.ast.StatementBase;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.xnio.ChannelListener;
import org.xnio.conduits.ConduitStreamSourceChannel;

import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicInteger;

public class MySQLReadListener implements ChannelListener<ConduitStreamSourceChannel> {
    private static final Logger LOG = LogManager.getLogger(MySQLReadListener.class);
    private final ConnectContext ctx;
    private final ConnectProcessor connectProcessor;
    private final MysqlPackageDecoder packageDecoder;
    // null unless the connection uses the compressed protocol
    private final MysqlCompressedPacketDecoder compressedDecoder;

    protected static final int DEFAULT_BUFFER_SIZE = 16 * 1024;
    private final ByteBuffer readBuffer = ByteBuffer.allocate(DEFAULT_BUFFER_SIZE);
    private final SSLDecoder sslDecoder;
    private volatile boolean terminated = false;
    private final AtomicInteger pendingTasks = new AtomicInteger(0);

    public MySQLReadListener(ConnectContext connectContext, ConnectProcessor connectProcessor) {
        this.ctx = connectContext;
        this.connectProcessor = connectProcessor;
        this.sslDecoder = this.ctx.getMysqlChannel().getSSLDecoder();
        MysqlCompression compression = this.ctx.getMysqlChannel().getCompression();
        this.compressedDecoder = compression == null ? null : new MysqlCompressedPacketDecoder(compression);
        this.packageDecoder = new MysqlPackageDecoder(compression == null);
    }

    @Override
    public void handleEvent(ConduitStreamSourceChannel channel) {
        try {
            while (true) {
                int bytesRead = channel.read(readBuffer);

                if (bytesRead == 0) {
                    return;
                }

                if (bytesRead == -1) {
                    terminated = true;
                    LOG.info("Client closed connection: {} remote={}", ctx.getConnectionId(),
                            ctx.getMysqlChannel().getRemoteHostPortString());
                    if (Config.mysql_service_kill_after_disconnect) {
                        // Hand the kill to a worker, the same way a request is handed over below.
                        // Cancelling takes the coordinator's lock, and the query's own thread holds
                        // that lock for the whole of fragment deployment - up to
                        // brpc_send_plan_fragment_timeout_ms. Running the kill here would park one
                        // of the few shared XNIO I/O threads for that long, and every other
                        // connection served by that thread stops being read in the meantime.
                        channel.getWorker().execute(this::killRunningQuery);
                    } else {
                        tryCleanup();
                    }
                    return;
                }

                readBuffer.flip();

                ByteBuffer plain;
                if (sslDecoder != null) {
                    sslDecoder.feed(readBuffer);
                    plain = sslDecoder.decode();
                } else {
                    plain = readBuffer;
                }

                if (compressedDecoder == null) {
                    packageDecoder.consume(plain);
                    dispatchRequests(channel, -1);
                } else {
                    compressedDecoder.consume(plain);
                    MysqlCompressedPacketDecoder.Packet packet;
                    while ((packet = compressedDecoder.poll()) != null) {
                        packageDecoder.consume(packet.payload());
                        dispatchRequests(channel, packet.sequenceId());
                    }
                }

                readBuffer.compact();
            }
        } catch (Throwable t) {
            try {
                LOG.error("Unexpected error in MySQLReadListener", t);
            } catch (OutOfMemoryError ignored) {
                // Keep the XNIO I/O thread alive when logging itself runs out of heap.
            }
            killAndCleanupQuietly();
        }
    }

    // compressedSequenceId: id of the compressed packet the polled requests ended in, -1 without compression
    private void dispatchRequests(ConduitStreamSourceChannel channel, int compressedSequenceId) {
        RequestPackage pkg;
        while ((pkg = packageDecoder.poll()) != null) {
            final RequestPackage req = compressedSequenceId < 0 ? pkg :
                    new RequestPackage(pkg.packageId(), pkg.byteBuffer(), compressedSequenceId);
            pendingTasks.incrementAndGet();
            channel.getWorker().execute(() -> {
                handleRequest(req);
            });
        }
    }

    private void tryCleanup() {
        if (terminated && pendingTasks.get() == 0) {
            ctx.cleanup();
        }
    }

    private void taskCompleted() {
        pendingTasks.decrementAndGet();
        tryCleanup();
    }

    private void killRunningQuery() {
        if (!ctx.isKilled() && ctx.getState().isRunning()) {
            ctx.kill(false, "client closed");
        }
        ctx.cleanup();
    }

    /**
     * Determines if the connection should be terminated.
     * <p>
     * Termination logic:
     * <ul>
     *   <li>Returns {@code true} if the terminated flag is already set (client disconnected)</li>
     *   <li>Returns {@code false} if no statement has been executed yet (executor is null)</li>
     *   <li>During graceful exit (leader transfer), returns {@code true} only if the last executed
     *       statement is NOT a pre-query SQL. Pre-query SQLs (like {@code select @@query_timeout},
     *       {@code set query_timeout=xxx}, {@code select connection_id()}) are initialization queries
     *       sent by JDBC drivers and should not cause connection termination to avoid breaking
     *       client connections during leadership transitions.</li>
     * </ul>
     *
     * @return {@code true} if the connection should be terminated, {@code false} otherwise
     */
    private boolean isTerminated() {
        if (terminated) {
            return true;
        }
        StmtExecutor executor = connectProcessor.getExecutor();
        if (executor == null) {
            return false;
        }
        final StatementBase lastStmt = executor.getParsedStmt();
        return GracefulExitFlag.isGracefulExit() && !SqlUtils.isPreQuerySQL(lastStmt);
    }

    private synchronized void handleRequest(RequestPackage req) {
        ctx.setThreadLocalInfo();
        try {
            connectProcessor.processOnce(req);
            if (ctx.isKilled() || isTerminated()) {
                ctx.stopAcceptQuery();
                ctx.cleanup();
            }
        } catch (RpcException e) {
            LOG.debug("Exception happened in one session({}).", ctx, e);
            ctx.setKilled();
            ctx.cleanup();
        } catch (Exception e) {
            LOG.warn("Exception happened in one session({}).", ctx, e);
            ctx.setKilled();
            ctx.cleanup();
        } catch (Throwable t) {
            try {
                LOG.error("Unexpected error happened in one session({}).", ctx, t);
            } catch (OutOfMemoryError ignored) {
                // Best effort logging when heap is exhausted.
            }
            killAndCleanupQuietly();
        } finally {
            taskCompleted();
            ConnectContext.remove();
        }
    }

    private void killAndCleanupQuietly() {
        try {
            ctx.setKilled();
        } catch (Throwable ignored) {
            // Best-effort cleanup on OOM/error path.
        }
        try {
            ctx.cleanup();
        } catch (Throwable ignored) {
            // Best-effort cleanup on OOM/error path.
        }
    }
}
