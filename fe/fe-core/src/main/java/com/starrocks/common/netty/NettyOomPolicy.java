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

package com.starrocks.common.netty;

import io.grpc.ManagedChannelProvider;
import io.grpc.ManagedChannelRegistry;
import io.grpc.ServerProvider;
import io.grpc.ServerRegistry;
import io.netty.channel.EventLoop;
import io.netty.channel.EventLoopErrorHandler;
import io.netty.channel.SingleThreadEventLoop;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Keeps the netty event loops of this process running after an OutOfMemoryError.
 *
 * <p>Since 4.1.54 netty rethrows any Error from an event loop, which ends its thread. Nothing replaces it: a listening
 * port stops accepting, and the connections and calls on it hang. The events that the failed iteration did not get to
 * are reported again by the next select, so it is safe to go on.
 *
 * <p>The official netty has no EventLoopErrorHandler. fe-core contains it, together with changed copies of
 * SingleThreadEventLoop and NioEventLoop, which must be copied again whenever netty is upgraded.
 */
public final class NettyOomPolicy implements EventLoopErrorHandler {
    // The version of netty that the copied classes are from.
    static final String PATCHED_NETTY_VERSION = "4.1.137.Final";

    private static final Logger LOG = LogManager.getLogger(NettyOomPolicy.class);

    // The next iteration may run out of memory again. Do not spin, but do not stall the connections for long either.
    private static final long PAUSE_MS = 100;

    private static final AtomicLong NUM_SURVIVED = new AtomicLong();

    private NettyOomPolicy() {
    }

    /** Applies to all event loops of the process, those of third-party libraries included. */
    public static void install() {
        try {
            SingleThreadEventLoop.setDefaultErrorHandler(new NettyOomPolicy());
        } catch (LinkageError e) {
            // The FE works without it as well, only an OutOfMemoryError ends event loops then.
            LOG.error("Netty event loops will not survive an OutOfMemoryError, because {} is ahead of fe-core on the classpath",
                    SingleThreadEventLoop.class.getProtectionDomain().getCodeSource(), e);
            return;
        }
        useUnshadedGrpc();
    }

    /**
     * Makes gRPC use the netty of this process. grpc-netty-shaded has a copy of its own that knows no error handler, and
     * the FE needs both on the classpath.
     */
    private static void useUnshadedGrpc() {
        ServerProvider server = ServerProvider.provider();
        if (isShaded(server)) {
            ServerRegistry.getDefaultRegistry().deregister(server);
        }
        ManagedChannelProvider channel = ManagedChannelProvider.provider();
        if (isShaded(channel)) {
            ManagedChannelRegistry.getDefaultRegistry().deregister(channel);
        }
        LOG.info("gRPC uses {} and {}", ServerProvider.provider().getClass().getName(),
                ManagedChannelProvider.provider().getClass().getName());
    }

    private static boolean isShaded(Object provider) {
        return provider.getClass().getName().startsWith("io.grpc.netty.shaded.");
    }

    @Override
    public boolean handle(EventLoop eventLoop, Error error) {
        if (!(error instanceof OutOfMemoryError)) {
            return false;
        }
        // Anything here may run out of memory as well, and what escapes ends the thread.
        try {
            long numSurvived = NUM_SURVIVED.incrementAndGet();
            LOG.warn("Netty event loop ran out of memory and goes on, {} times in this process", numSurvived, error);
        } catch (Throwable ignored) {
            // nothing left to do about it
        }
        try {
            Thread.sleep(PAUSE_MS);
        } catch (Throwable ignored) {
            // go on without the pause
        }
        return true;
    }

    public static long getNumSurvived() {
        return NUM_SURVIVED.get();
    }
}
