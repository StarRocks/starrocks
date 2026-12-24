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

package com.starrocks;

import com.starrocks.common.Config;
import com.starrocks.rpc.BrpcProxy;
import com.starrocks.server.GracefulExitFlag;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.concurrent.atomic.AtomicInteger;

class StarRocksFEServerTest {
    @Test
    void testBrpcClientExitPolicy() {
        boolean previous = Config.exit_on_brpc_client_fatal_error;
        boolean stopped = StarRocksFEServer.stopped;
        AtomicInteger status = new AtomicInteger();
        try (MockedStatic<BrpcProxy> client = Mockito.mockStatic(BrpcProxy.class);
                MockedStatic<GracefulExitFlag> gracefulExit = Mockito.mockStatic(GracefulExitFlag.class)) {
            Config.exit_on_brpc_client_fatal_error = false;
            StarRocksFEServer.checkBrpcClient(status::set);
            client.verifyNoInteractions();

            Config.exit_on_brpc_client_fatal_error = true;
            client.when(BrpcProxy::getStoppedEventLoopIndex).thenReturn(-1);
            StarRocksFEServer.checkBrpcClient(status::set);
            Assertions.assertEquals(0, status.get());

            client.when(BrpcProxy::getStoppedEventLoopIndex).thenReturn(3);
            StarRocksFEServer.stopped = true;
            StarRocksFEServer.checkBrpcClient(status::set);
            Assertions.assertEquals(0, status.get());

            StarRocksFEServer.stopped = false;
            gracefulExit.when(GracefulExitFlag::isGracefulExit).thenReturn(true);
            StarRocksFEServer.checkBrpcClient(status::set);
            Assertions.assertEquals(0, status.get());

            gracefulExit.when(GracefulExitFlag::isGracefulExit).thenReturn(false);
            StarRocksFEServer.checkBrpcClient(status::set);
            Assertions.assertEquals(-1, status.get());
        } finally {
            StarRocksFEServer.stopped = stopped;
            Config.exit_on_brpc_client_fatal_error = previous;
        }
    }
}
