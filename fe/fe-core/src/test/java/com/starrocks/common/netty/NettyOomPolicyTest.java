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
import io.grpc.ServerProvider;
import io.netty.channel.EventLoop;
import io.netty.channel.EventLoopErrorHandler;
import io.netty.channel.SelectStrategy;
import io.netty.channel.SelectStrategyFactory;
import io.netty.channel.SingleThreadEventLoop;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.util.Version;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.channels.spi.SelectorProvider;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public class NettyOomPolicyTest {
    private final AtomicReference<Error> nextError = new AtomicReference<>();
    private NioEventLoopGroup group;

    @BeforeEach
    public void setUp() {
        // Created before the policy is installed, which has to apply to existing event loops as well.
        SelectStrategyFactory failing = () -> (supplier, hasTasks) -> {
            Error error = nextError.getAndSet(null);
            if (error != null) {
                throw error;
            }
            return hasTasks ? supplier.get() : SelectStrategy.SELECT;
        };
        group = new NioEventLoopGroup(1, (Executor) null, SelectorProvider.provider(), failing);
        NettyOomPolicy.install();
    }

    @AfterEach
    public void tearDown() {
        SingleThreadEventLoop.setDefaultErrorHandler(EventLoopErrorHandler.RETHROW);
        group.shutdownGracefully(0, 0, TimeUnit.SECONDS);
    }

    @Test
    public void testCopiedClassesMatchNettyVersion() {
        Assertions.assertEquals(NettyOomPolicy.PATCHED_NETTY_VERSION,
                Version.identify().get("netty-transport").artifactVersion(),
                "netty was upgraded: copy SingleThreadEventLoop and NioEventLoop in fe-core from the new version, "
                        + "apply the change of https://github.com/netty/netty/pull/18968 again, "
                        + "and update PATCHED_NETTY_VERSION");
    }

    @Test
    public void testSurvivesOutOfMemory() throws Exception {
        EventLoop loop = group.next();
        Thread thread = loop.submit(Thread::currentThread).get(10, TimeUnit.SECONDS);
        long numSurvived = NettyOomPolicy.getNumSurvived();
        nextError.set(new OutOfMemoryError("injected"));
        for (int i = 0; i < 3; i++) {
            Assertions.assertSame(thread, loop.submit(Thread::currentThread).get(10, TimeUnit.SECONDS));
        }
        Assertions.assertNull(nextError.get());
        Assertions.assertEquals(numSurvived + 1, NettyOomPolicy.getNumSurvived());
        Assertions.assertFalse(loop.isShuttingDown());
    }

    @Test
    public void testOtherErrorsEndTheEventLoop() throws Exception {
        EventLoop loop = group.next();
        loop.submit(Thread::currentThread).get(10, TimeUnit.SECONDS);
        nextError.set(new StackOverflowError("injected"));
        loop.execute(() -> { });
        Assertions.assertTrue(loop.awaitTermination(10, TimeUnit.SECONDS));
    }

    @Test
    public void testGrpcUsesUnshadedNetty() {
        Assertions.assertEquals("io.grpc.netty.NettyServerProvider", ServerProvider.provider().getClass().getName());
        Assertions.assertEquals("io.grpc.netty.NettyChannelProvider",
                ManagedChannelProvider.provider().getClass().getName());
    }
}
