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

package com.starrocks.http;

import com.starrocks.common.StarRocksException;
import com.starrocks.qe.RowBatch;
import com.starrocks.qe.scheduler.Coordinator;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.thrift.TResultBatch;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.Mockito;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

public class HttpResultSenderTest {
    @Test
    @Timeout(60)
    public void testCancelEndsTheWaitForStalledClient() throws Exception {
        // the client keeps the connection open but reads nothing
        Channel channel = Mockito.mock(Channel.class);
        Mockito.when(channel.isActive()).thenReturn(true);
        Mockito.when(channel.isWritable()).thenReturn(false);
        ChannelHandlerContext nettyContext = Mockito.mock(ChannelHandlerContext.class);
        Mockito.when(nettyContext.channel()).thenReturn(channel);

        AtomicInteger checks = new AtomicInteger();
        HttpConnectContext context = Mockito.mock(HttpConnectContext.class);
        Mockito.when(context.getNettyChannel()).thenReturn(nettyContext);
        Mockito.when(context.getQueryId()).thenReturn(new UUID(1, 2));
        Mockito.when(context.isStatementCancelled()).thenAnswer(invocation -> checks.incrementAndGet() > 300);

        TResultBatch rows = new TResultBatch();
        rows.setRows(List.of(ByteBuffer.wrap("{}".getBytes(StandardCharsets.UTF_8))));
        RowBatch batch = new RowBatch();
        batch.setBatch(rows);
        Coordinator coordinator = Mockito.mock(Coordinator.class);
        Mockito.when(coordinator.getNext()).thenReturn(batch);
        ExecPlan plan = Mockito.mock(ExecPlan.class);
        Mockito.when(plan.getColNames()).thenReturn(List.of());
        Mockito.when(plan.getOutputExprs()).thenReturn(List.of());

        Assertions.assertThrows(StarRocksException.class,
                () -> new HttpResultSender(context).sendQueryResult(coordinator, plan, "select 1"));
        Assertions.assertEquals(301, checks.get());
    }
}
