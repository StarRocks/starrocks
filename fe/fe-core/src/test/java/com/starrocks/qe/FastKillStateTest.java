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

import com.starrocks.common.ErrorCode;
import com.starrocks.proto.PPlanFragmentCancelReason;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public class FastKillStateTest {
    @Test
    public void testKillBeforeAttachAndRetry() {
        UUID id = UUID.randomUUID();
        StatementCancellation statement = new StatementCancellation(id);
        Assertions.assertTrue(statement.matches(id.toString()));
        statement.cancel("first");
        statement.cancel("second");
        AtomicReference<String> first = new AtomicReference<>();
        AtomicReference<String> retry = new AtomicReference<>();
        statement.attach((reason, msg) -> first.set(msg));
        statement.attach((reason, msg) -> retry.set(msg));
        Assertions.assertEquals("first", first.get());
        Assertions.assertEquals("first", retry.get());
        StatementCancellation.Cancelled thrown =
                Assertions.assertThrows(StatementCancellation.Cancelled.class, statement::check);
        Assertions.assertEquals(PPlanFragmentCancelReason.USER_CANCEL, thrown.getCancelReason());
        Assertions.assertEquals("first", thrown.getReason());
    }

    @Test
    public void testLateKillDoesNotReachReusedConnection() {
        StatementCancellation old = new StatementCancellation(UUID.randomUUID());
        AtomicReference<String> invoked = new AtomicReference<>();
        old.attach((reason, msg) -> invoked.set(msg));
        old.detach();
        UUID nextId = UUID.randomUUID();
        StatementCancellation next = new StatementCancellation(nextId);
        next.attach((reason, msg) -> invoked.set(msg));
        old.cancel("late kill");
        Assertions.assertFalse(old.matches(nextId.toString()));
        Assertions.assertNull(invoked.get());
        next.check();
    }

    @Test
    public void testSlowCoordinatorDoesNotHoldPublicationMonitor() throws Exception {
        StatementCancellation statement = new StatementCancellation(UUID.randomUUID());
        CountDownLatch entered = new CountDownLatch(1);
        CompletableFuture<Void> release = new CompletableFuture<>();
        statement.attach((reason, msg) -> {
            entered.countDown();
            release.join();
        });
        CompletableFuture<Void> kill = CompletableFuture.runAsync(() -> statement.cancel("kill"));
        try {
            Assertions.assertTrue(entered.await(5, TimeUnit.SECONDS));
            AtomicReference<String> retry = new AtomicReference<>();
            CompletableFuture.runAsync(() -> statement.attach((reason, msg) -> retry.set(msg)))
                    .get(5, TimeUnit.SECONDS);
            Assertions.assertEquals("kill", retry.get());
        } finally {
            release.complete(null);
            kill.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testTimeoutCancellationPreservesReasonAndErrType() {
        StatementCancellation statement = new StatementCancellation(UUID.randomUUID());
        String timeoutMsg = "Query exceeded query_timeout of 30 seconds";
        statement.cancel(PPlanFragmentCancelReason.TIMEOUT, timeoutMsg);
        StatementCancellation.Cancelled thrown =
                Assertions.assertThrows(StatementCancellation.Cancelled.class, statement::check);
        Assertions.assertEquals(PPlanFragmentCancelReason.TIMEOUT, thrown.getCancelReason());
        Assertions.assertEquals(timeoutMsg, thrown.getMessage());

        QueryState timeoutState = new QueryState();
        thrown.applyTo(timeoutState);
        Assertions.assertEquals(QueryState.MysqlStateType.ERR, timeoutState.getStateType());
        Assertions.assertEquals(QueryState.ErrType.EXEC_TIME_OUT, timeoutState.getErrType());
        Assertions.assertEquals(timeoutMsg, timeoutState.getErrorMessage());
        Assertions.assertNull(timeoutState.getErrorCode());

        StatementCancellation userKill = new StatementCancellation(UUID.randomUUID());
        userKill.cancel(PPlanFragmentCancelReason.USER_CANCEL, "killed manually");
        StatementCancellation.Cancelled killThrown =
                Assertions.assertThrows(StatementCancellation.Cancelled.class, userKill::check);
        QueryState killState = new QueryState();
        killThrown.applyTo(killState);
        Assertions.assertEquals(QueryState.MysqlStateType.ERR, killState.getStateType());
        Assertions.assertEquals(ErrorCode.ERR_QUERY_INTERRUPTED, killState.getErrorCode());
        Assertions.assertEquals("Query has been cancelled: killed manually", killState.getErrorMessage());
    }

    @Test
    public void testSubQueryIdAndCustomQueryIdMatching() {
        UUID primaryId = UUID.randomUUID();
        UUID subId = UUID.randomUUID();
        StatementCancellation statement = new StatementCancellation(primaryId, "custom-1");

        Assertions.assertTrue(statement.matchesQueryId(primaryId.toString()));
        Assertions.assertFalse(statement.matchesQueryId(subId.toString()));
        Assertions.assertTrue(statement.matchesCustomQueryId("custom-1"));
        Assertions.assertFalse(statement.matchesCustomQueryId("custom-2"));

        statement.setSubQueryId(subId);
        Assertions.assertTrue(statement.matchesQueryId(primaryId.toString()));
        Assertions.assertTrue(statement.matchesQueryId(subId.toString()));

        statement.setCustomQueryId("custom-hint");
        Assertions.assertTrue(statement.matchesCustomQueryId("custom-hint"));

        statement.clearSubQueryId();
        Assertions.assertFalse(statement.matchesQueryId(subId.toString()));
        Assertions.assertTrue(statement.matchesQueryId(primaryId.toString()));
    }

    @Test
    public void testConnectContextStatementLifecycleAndErrorCodeGuard() {
        ConnectContext ctx = new ConnectContext();
        UUID firstId = UUID.randomUUID();
        StatementCancellation first = ctx.beginStatement(firstId);
        Assertions.assertTrue(ctx.isStatementManaged());
        Assertions.assertTrue(ctx.matchesQueryId(firstId.toString()));
        Assertions.assertFalse(ctx.isStatementCancelled());

        first.cancel("kill before executor");
        Assertions.assertTrue(ctx.isStatementCancelled());
        Assertions.assertThrows(StatementCancellation.Cancelled.class, ctx::checkQueryCancelled);

        // Multi-statement transition detaches the previous statement before installing the next one.
        UUID secondId = UUID.randomUUID();
        StatementCancellation second = ctx.beginStatement(secondId);
        Assertions.assertFalse(ctx.isStatementCancelled());
        Assertions.assertTrue(ctx.matchesQueryId(secondId.toString()));
        Assertions.assertFalse(ctx.matchesQueryId(firstId.toString()));

        // A delayed error-code write for the retired first statement must not pollute the second statement.
        ctx.setErrorCodeIfActive(first, ErrorCode.ERR_QUERY_INTERRUPTED);
        Assertions.assertNull(ctx.getState().getErrorCode());

        ctx.setErrorCodeIfActive(second, ErrorCode.ERR_QUERY_INTERRUPTED);
        Assertions.assertEquals(ErrorCode.ERR_QUERY_INTERRUPTED, ctx.getState().getErrorCode());

        // Finishing the statement clears queryId, activeStatement, and custom_query_id matchability.
        ctx.getSessionVariable().setCustomQueryId("stale-custom");
        ctx.finishStatement();
        Assertions.assertNull(ctx.getActiveStatement());
        Assertions.assertNull(ctx.getQueryId());
        Assertions.assertFalse(ctx.matchesQueryId(secondId.toString()));
        Assertions.assertFalse(ctx.matchesCustomQueryId("stale-custom"));
    }

    @Test
    public void testKillBeforeDeploymentPreventsBegin() {
        DeploymentCancellation deployment = new DeploymentCancellation();
        Assertions.assertFalse(deployment.deferToOwner(PPlanFragmentCancelReason.USER_CANCEL, "before"));
        Assertions.assertTrue(deployment.requested());
        Assertions.assertFalse(deployment.begin());
    }

    @Test
    public void testKillDuringDeploymentTransferredOnce() {
        DeploymentCancellation deployment = new DeploymentCancellation();
        Assertions.assertTrue(deployment.begin());
        Assertions.assertTrue(deployment.deferToOwner(PPlanFragmentCancelReason.USER_CANCEL, "first"));
        Assertions.assertTrue(deployment.deferToOwner(PPlanFragmentCancelReason.TIMEOUT, "second"));
        Assertions.assertTrue(deployment.requested());
        StatementCancellation.CancelRequest pending = deployment.finish();
        Assertions.assertNotNull(pending);
        Assertions.assertEquals(PPlanFragmentCancelReason.USER_CANCEL, pending.cancelReason());
        Assertions.assertEquals("first", pending.message());
        Assertions.assertFalse(deployment.begin());
    }

    @Test
    public void testKillAfterDeploymentRemainsCallerResponsibilityEvenOnRepeatedKill() {
        DeploymentCancellation deployment = new DeploymentCancellation();
        Assertions.assertTrue(deployment.begin());
        Assertions.assertNull(deployment.finish());
        Assertions.assertFalse(deployment.requested());
        Assertions.assertFalse(deployment.deferToOwner(PPlanFragmentCancelReason.USER_CANCEL, "after"));
        // Subsequent KILL when not deploying must still remain caller responsibility (not silently deferred).
        Assertions.assertFalse(deployment.deferToOwner(PPlanFragmentCancelReason.USER_CANCEL, "after-second"));
    }

    @Test
    public void testConcurrentExitNeverLosesCancellation() throws Exception {
        for (int i = 0; i < 1000; i++) {
            DeploymentCancellation deployment = new DeploymentCancellation();
            Assertions.assertTrue(deployment.begin());
            CompletableFuture<Boolean> deferred = CompletableFuture.supplyAsync(
                    () -> deployment.deferToOwner(PPlanFragmentCancelReason.USER_CANCEL, "kill"));
            StatementCancellation.CancelRequest pending = deployment.finish();
            boolean isDeferred = deferred.get(5, TimeUnit.SECONDS);
            Assertions.assertEquals(isDeferred ? "kill" : null, pending == null ? null : pending.message());
            Assertions.assertTrue(deployment.requested());
        }
    }

    @Test
    public void testDeploymentCancellationResetClearsState() {
        DeploymentCancellation deployment = new DeploymentCancellation();
        Assertions.assertTrue(deployment.begin());
        Assertions.assertTrue(deployment.deferToOwner(PPlanFragmentCancelReason.INTERNAL_ERROR, "worker died"));
        Assertions.assertTrue(deployment.requested());

        deployment.reset();
        Assertions.assertFalse(deployment.requested());
        Assertions.assertNull(deployment.getCancelRequest());
        Assertions.assertTrue(deployment.begin());
        Assertions.assertNull(deployment.finish());
    }
}
