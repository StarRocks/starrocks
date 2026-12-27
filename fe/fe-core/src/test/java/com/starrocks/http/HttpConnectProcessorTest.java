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

import com.google.common.collect.Sets;
import com.starrocks.authentication.AuthenticationMgr;
import com.starrocks.authorization.PrivilegeBuiltinConstants;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.metric.MetricRepo;
import com.starrocks.mysql.MysqlCommand;
import com.starrocks.proto.PPlanFragmentCancelReason;
import com.starrocks.proto.PQueryStatistics;
import com.starrocks.qe.ConnectProcessor;
import com.starrocks.qe.StatementCancellation;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.utframe.UtFrameUtils;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.net.InetSocketAddress;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

public class HttpConnectProcessorTest {

    @BeforeAll
    public static void beforeClass() {
        MetricRepo.init();
        UtFrameUtils.createMinStarRocksCluster();
    }

    // QueryFEAllocatedMemory is measured against a per-statement baseline. Without one, an HTTP query reports
    // everything its worker thread has allocated across all the requests it has served.
    @Test
    public void testHandleQuerySetsAllocatedMemoryBaseline() throws Exception {
        HttpConnectContext ctx = new HttpConnectContext();
        ctx.setCurrentUserIdentity(UserIdentity.ROOT);
        ctx.setCurrentRoleIds(Sets.newHashSet(PrivilegeBuiltinConstants.ROOT_ROLE_ID));
        ctx.setQualifiedUser(AuthenticationMgr.ROOT_USER);
        ctx.setGlobalStateMgr(GlobalStateMgr.getCurrentState());
        ctx.setThreadLocalInfo();
        ctx.setStatement(UtFrameUtils.parseStmtWithNewParser("show catalogs", ctx));
        ctx.setCurrentThreadAllocatedMemory(0);

        long allocatedBefore = ConnectProcessor.getThreadAllocatedBytes(Thread.currentThread().getId());
        Assumptions.assumeTrue(allocatedBefore > 0, "thread allocated memory measurement is not supported");

        AtomicLong baselineAtAudit = new AtomicLong(-1);
        new HttpConnectProcessor(ctx) {
            @Override
            public void auditAfterExec(String origStmt, StatementBase parsedStmt, PQueryStatistics statistics) {
                baselineAtAudit.set(ctx.getCurrentThreadAllocatedMemory());
            }
        }.processOnce();

        Assertions.assertTrue(baselineAtAudit.get() >= allocatedBefore,
                "baseline " + baselineAtAudit.get() + " was not set at the start of the query");
    }

    @Test
    public void testHttpConnectContextCheckTimeoutPreservesNettyCleanupAndStatementCancel() {
        ChannelHandlerContext channelCtx = Mockito.mock(ChannelHandlerContext.class);
        Channel channel = Mockito.mock(Channel.class);
        ChannelFuture closeFuture = Mockito.mock(ChannelFuture.class);
        Mockito.when(channelCtx.channel()).thenReturn(channel);
        Mockito.when(channel.remoteAddress()).thenReturn(new InetSocketAddress("127.0.0.1", 12345));
        Mockito.when(channelCtx.close()).thenReturn(closeFuture);

        // 1. Active query timeout cancels statement with TIMEOUT and keeps Netty channel open.
        HttpConnectContext queryCtx = new HttpConnectContext();
        queryCtx.setNettyChannel(channelCtx);
        queryCtx.setCommand(MysqlCommand.COM_QUERY);
        queryCtx.setStartTime();
        queryCtx.getSessionVariable().setQueryTimeoutS(1);
        queryCtx.beginStatement(UUID.randomUUID());

        Assertions.assertTrue(queryCtx.checkTimeout(queryCtx.getStartTime() + 5_000L));
        Assertions.assertTrue(queryCtx.isStatementCancelled());
        StatementCancellation.Cancelled cancelled =
                Assertions.assertThrows(StatementCancellation.Cancelled.class, queryCtx::checkQueryCancelled);
        Assertions.assertEquals(PPlanFragmentCancelReason.TIMEOUT, cancelled.getCancelReason());
        Assertions.assertFalse(queryCtx.isKilled());
        Mockito.verify(channelCtx, Mockito.never()).close();

        // 2. Idle keep-alive wait timeout closes Netty channel instead of falling back to MysqlChannel kill.
        HttpConnectContext idleCtx = new HttpConnectContext();
        idleCtx.setNettyChannel(channelCtx);
        idleCtx.setCommand(MysqlCommand.COM_SLEEP);
        idleCtx.setStartTime();
        long afterWaitTimeout = idleCtx.getStartTime() + (idleCtx.getSessionVariable().getWaitTimeoutS() + 5L) * 1000L;

        Assertions.assertTrue(idleCtx.checkTimeout(afterWaitTimeout));
        Assertions.assertTrue(idleCtx.isKilled());
        Mockito.verify(channelCtx, Mockito.times(1)).close();
    }
}
