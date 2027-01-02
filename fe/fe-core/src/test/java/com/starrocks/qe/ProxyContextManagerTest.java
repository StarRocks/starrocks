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

package com.starrocks.qe;

import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

public class ProxyContextManagerTest {
    @Test
    public void testLateForwardCompletionDoesNotUnregisterRetry() throws Exception {
        ProxyContextManager manager = new ProxyContextManager();
        ConnectContext first = new ConnectContext();
        ConnectContext retry = new ConnectContext();
        UUID queryId = UUID.randomUUID();
        first.setQueryId(queryId);
        retry.setQueryId(queryId);

        // A read timeout can leave the original RPC running on the leader. Both attempts
        // have the same connection and query IDs, but their execution contexts differ.
        var original = manager.guard("follower", 7, first, true);
        try (var ignored = manager.guard("follower", 7, retry, true)) {
            original.close();
            assertSame(retry, manager.getContext("follower", 7));
            assertSame(retry, manager.getContextByQueryId(queryId.toString()));
        }
        assertNull(manager.getContext("follower", 7));
        assertNull(manager.getContextByQueryId(queryId.toString()));
    }

    @Test
    public void testLateForwardCompletionDoesNotUnregisterNextStatement() throws Exception {
        ProxyContextManager manager = new ProxyContextManager();
        var original = manager.guard("follower", 7, new ConnectContext(), true);
        ConnectContext retry = new ConnectContext();
        try (var ignored = manager.guard("follower", 7, retry, true)) {
            assertSame(retry, manager.getContext("follower", 7));
        }
        assertNull(manager.getContext("follower", 7));
        ConnectContext next = new ConnectContext();
        try (var ignored = manager.guard("follower", 7, next, true)) {
            original.close();
            assertSame(next, manager.getContext("follower", 7));
        }
        assertNull(manager.getContext("follower", 7));
    }
}
