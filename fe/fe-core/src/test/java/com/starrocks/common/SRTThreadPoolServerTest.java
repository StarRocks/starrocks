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

package com.starrocks.common;

import org.apache.thrift.TProcessor;
import org.apache.thrift.transport.TServerTransport;
import org.apache.thrift.transport.TTransport;
import org.apache.thrift.transport.TTransportException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;

public class SRTThreadPoolServerTest {

    @Test
    public void testAcceptOutOfMemoryKeepsAcceptorLoopAlive() throws Exception {
        TServerTransport serverTransport = Mockito.mock(TServerTransport.class);
        TTransport secondClient = Mockito.mock(TTransport.class);
        ExecutorService executor = Mockito.mock(ExecutorService.class);

        SRTThreadPoolServer server = new SRTThreadPoolServer(
                new SRTThreadPoolServer.Args(serverTransport)
                        .processor(Mockito.mock(TProcessor.class))
                        .executorService(executor));
        AtomicInteger acceptCalls = new AtomicInteger(0);
        Mockito.when(serverTransport.accept()).thenAnswer(invocation -> {
            int call = acceptCalls.getAndIncrement();
            if (call == 0) {
                throw new OutOfMemoryError("injected");
            }
            if (call == 1) {
                return secondClient;
            }
            server.stop();
            throw new TTransportException("stop test server");
        });

        Assertions.assertTimeoutPreemptively(Duration.ofSeconds(5), server::execute);

        Mockito.verify(executor, Mockito.times(1)).execute(Mockito.any(Runnable.class));
    }

    @Test
    public void testAcceptOutOfMemoryPreservesInterruptDuringBackoff() throws Exception {
        TServerTransport serverTransport = Mockito.mock(TServerTransport.class);
        ExecutorService executor = Mockito.mock(ExecutorService.class);

        SRTThreadPoolServer server = new SRTThreadPoolServer(
                new SRTThreadPoolServer.Args(serverTransport)
                        .processor(Mockito.mock(TProcessor.class))
                        .executorService(executor));
        AtomicInteger acceptCalls = new AtomicInteger(0);
        Mockito.when(serverTransport.accept()).thenAnswer(invocation -> {
            if (acceptCalls.getAndIncrement() == 0) {
                Thread.currentThread().interrupt();
                throw new OutOfMemoryError("injected");
            }
            server.stop();
            throw new TTransportException("stop test server");
        });

        boolean interrupted = Assertions.assertTimeoutPreemptively(Duration.ofSeconds(5), () -> {
            server.execute();
            return Thread.currentThread().isInterrupted();
        });
        Assertions.assertTrue(interrupted);
    }

    @Test
    public void testSubmitClientClosesClientWhenExecutorThrowsError() {
        TServerTransport serverTransport = Mockito.mock(TServerTransport.class);
        TTransport client = Mockito.mock(TTransport.class);
        ExecutorService executor = Mockito.mock(ExecutorService.class);
        Mockito.doThrow(new OutOfMemoryError("injected")).when(executor).execute(Mockito.any(Runnable.class));

        SRTThreadPoolServer server = new SRTThreadPoolServer(
                new SRTThreadPoolServer.Args(serverTransport)
                        .processor(Mockito.mock(TProcessor.class))
                        .executorService(executor));

        Assertions.assertDoesNotThrow(() -> server.submitClient(client));
        Mockito.verify(client).close();
    }

    @Test
    public void testSubmitClientIgnoresCloseFailureWhenExecutorThrowsError() {
        TServerTransport serverTransport = Mockito.mock(TServerTransport.class);
        TTransport client = Mockito.mock(TTransport.class);
        ExecutorService executor = Mockito.mock(ExecutorService.class);
        Mockito.doThrow(new OutOfMemoryError("injected")).when(executor).execute(Mockito.any(Runnable.class));
        Mockito.doThrow(new RuntimeException("close failed")).when(client).close();

        SRTThreadPoolServer server = new SRTThreadPoolServer(
                new SRTThreadPoolServer.Args(serverTransport)
                        .processor(Mockito.mock(TProcessor.class))
                        .executorService(executor));

        Assertions.assertDoesNotThrow(() -> server.submitClient(client));
        Mockito.verify(client).close();
    }
}
