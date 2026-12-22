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

package com.starrocks.qe.scheduler;

import com.starrocks.common.StarRocksException;
import com.starrocks.planner.PlanFragment;
import com.starrocks.planner.PlanFragmentId;
import com.starrocks.planner.PlanNode;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.scheduler.dag.ExecutionDAG;
import com.starrocks.qe.scheduler.dag.ExecutionFragment;
import com.starrocks.qe.scheduler.dag.FragmentInstanceExecState;
import com.starrocks.qe.scheduler.dag.JobSpec;
import com.starrocks.qe.scheduler.dag.PhasedExecutionSchedule;
import com.starrocks.qe.scheduler.dag.SingleNodeSchedule;
import com.starrocks.qe.scheduler.slot.DeployState;
import com.starrocks.thrift.TQueryOptions;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TUniqueId;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class DeployerCancellationTest {
    @Test
    public void testCancelledBatchDrainsSubmittedPrefixAndInvokesPostCancelHandler() throws Exception {
        JobSpec jobSpec = Mockito.mock(JobSpec.class);
        FragmentInstanceExecState first = Mockito.mock(FragmentInstanceExecState.class);
        FragmentInstanceExecState second = Mockito.mock(FragmentInstanceExecState.class);
        AtomicBoolean cancelled = new AtomicBoolean();
        List<FragmentInstanceExecState> postCancelled = new ArrayList<>();
        TQueryOptions options = new TQueryOptions();
        options.setQuery_timeout(30);
        options.setQuery_delivery_timeout(30);

        Mockito.when(jobSpec.getQueryOptions()).thenReturn(options);
        Mockito.doAnswer(invocation -> {
            cancelled.set(true);
            return null;
        }).when(first).deployAsync();
        Mockito.when(first.waitForDeploymentCompletion(Mockito.anyLong()))
                .thenReturn(new FragmentInstanceExecState.DeploymentResult(TStatusCode.OK, null, null));

        ConnectContext context = new ConnectContext();
        context.getSessionVariable().setEnablePlanSerializeConcurrently(false);
        Deployer deployer = new Deployer(context, jobSpec, null, null,
                (status, execution, failure) -> Assertions.fail("Unexpected deployment failure"), true);
        deployer.setCancellationRequested(cancelled::get);
        deployer.setPostCancelHandler(postCancelled::addAll);
        DeployState state = new DeployState();
        state.getThreeStageExecutionsToDeploy().get(0).add(first);
        state.getThreeStageExecutionsToDeploy().get(0).add(second);

        Assertions.assertThrows(StarRocksException.class, () -> deployer.deployFragments(state));
        Mockito.verify(first, Mockito.times(1)).deployAsync();
        Mockito.verify(first, Mockito.times(1)).waitForDeploymentCompletion(Mockito.anyLong());
        Mockito.verify(second, Mockito.never()).deployAsync();
        Mockito.verify(second, Mockito.never()).waitForDeploymentCompletion(Mockito.anyLong());
        Assertions.assertEquals(List.of(first), postCancelled);
    }

    @Test
    public void testSingleNodeScheduleStopsBeforeDeployWhenCancelled() {
        Coordinator coordinator = Mockito.mock(Coordinator.class);
        ExecutionDAG dag = Mockito.mock(ExecutionDAG.class);
        ExecutionFragment root = Mockito.mock(ExecutionFragment.class);
        PlanFragment rootPlanFragment = Mockito.mock(PlanFragment.class);
        PlanNode rootPlanNode = Mockito.mock(PlanNode.class);
        Mockito.when(rootPlanNode.getChildren()).thenReturn(new ArrayList<>());
        Mockito.when(rootPlanFragment.getPlanRoot()).thenReturn(rootPlanNode);
        Mockito.when(root.getFragmentId()).thenReturn(new PlanFragmentId(0));
        Mockito.when(root.getPlanFragment()).thenReturn(rootPlanFragment);
        Mockito.when(root.childrenSize()).thenReturn(0);
        Mockito.when(dag.getRootFragment()).thenReturn(root);
        JobSpec jobSpec = Mockito.mock(JobSpec.class);
        TQueryOptions options = new TQueryOptions();
        options.setQuery_timeout(30);
        options.setQuery_delivery_timeout(30);

        Mockito.when(jobSpec.getQueryOptions()).thenReturn(options);
        Mockito.when(dag.getFragmentsInTopologicalOrderFromRoot())
                .thenReturn(Collections.singletonList(Collections.<ExecutionFragment>emptyList()));

        ConnectContext context = new ConnectContext();
        Deployer deployer = new Deployer(context, jobSpec, dag, null,
                (status, execution, failure) -> Assertions.fail("Unexpected deployment failure"), true);
        deployer.setCancellationRequested(() -> true);

        SingleNodeSchedule schedule = new SingleNodeSchedule();
        schedule.prepareSchedule(coordinator, deployer, dag);
        Assertions.assertThrows(StarRocksException.class, () -> schedule.schedule(new Coordinator.ScheduleOption()));
    }

    @Test
    public void testPhasedScheduleStopsNextTurnWhenCancelled() throws Exception {
        Coordinator coordinator = Mockito.mock(Coordinator.class);
        ExecutionDAG dag = Mockito.mock(ExecutionDAG.class);
        ExecutionFragment root = Mockito.mock(ExecutionFragment.class);
        PlanFragment rootPlanFragment = Mockito.mock(PlanFragment.class);
        PlanNode rootPlanNode = Mockito.mock(PlanNode.class);
        Mockito.when(rootPlanNode.getChildren()).thenReturn(new ArrayList<>());
        Mockito.when(rootPlanFragment.getPlanRoot()).thenReturn(rootPlanNode);
        Mockito.when(root.getFragmentId()).thenReturn(new PlanFragmentId(0));
        Mockito.when(root.getPlanFragment()).thenReturn(rootPlanFragment);
        Mockito.when(root.childrenSize()).thenReturn(0);
        Mockito.when(dag.getRootFragment()).thenReturn(root);
        JobSpec jobSpec = Mockito.mock(JobSpec.class);
        TQueryOptions options = new TQueryOptions();
        options.setQuery_timeout(30);
        options.setQuery_delivery_timeout(30);
        Mockito.when(jobSpec.getQueryOptions()).thenReturn(options);

        ConnectContext context = new ConnectContext();
        Deployer deployer = new Deployer(context, jobSpec, dag, null,
                (status, execution, failure) -> Assertions.fail("Unexpected deployment failure"), true);
        deployer.setCancellationRequested(() -> true);

        PhasedExecutionSchedule schedule = new PhasedExecutionSchedule(context);
        schedule.prepareSchedule(coordinator, deployer, dag);
        // Cancelled via scheduler.cancel() returns cleanly without deploying.
        schedule.cancel();
        schedule.tryScheduleNextTurn(new TUniqueId(1, 1));

        // Even before scheduler.cancel(), deployer cancellation prevents schedule() from deploying.
        PhasedExecutionSchedule schedule2 = new PhasedExecutionSchedule(context);
        schedule2.prepareSchedule(coordinator, deployer, dag);
        Assertions.assertThrows(StarRocksException.class, () -> schedule2.schedule(new Coordinator.ScheduleOption()));
    }

    @Test
    public void testAlreadyCancelledDoesNotWait() {
        CompletableFuture<Void> pending = new CompletableFuture<>();
        Assertions.assertThrows(StarRocksException.class,
                () -> Deployer.waitForSerialization(pending, () -> true, "test-query-id"));
        Assertions.assertFalse(pending.isCancelled());
    }

    @Test
    public void testCancellationAfterTimedWait() {
        AtomicBoolean cancelled = new AtomicBoolean();
        AtomicInteger waits = new AtomicInteger();
        CompletableFuture<Void> pending = new CompletableFuture<>() {
            @Override
            public Void get(long timeout, TimeUnit unit) throws TimeoutException {
                Assertions.assertEquals(50, unit.toMillis(timeout));
                waits.incrementAndGet();
                cancelled.set(true);
                throw new TimeoutException();
            }
        };
        Assertions.assertThrows(StarRocksException.class,
                () -> Deployer.waitForSerialization(pending, cancelled::get, "test-query-id"));
        Assertions.assertEquals(1, waits.get());
        // Do not mutate a serializer's Future or pretend its task has stopped.
        Assertions.assertFalse(pending.isDone());
    }

    @Test
    public void testSuccessfulSerialization() throws Exception {
        Deployer.waitForSerialization(CompletableFuture.completedFuture(null), () -> false, "test-query-id");
    }

    @Test
    public void testFailurePreserved() {
        CompletableFuture<Void> failed = new CompletableFuture<>();
        IllegalStateException cause = new IllegalStateException("serializer failed");
        failed.completeExceptionally(cause);
        ExecutionException exception = Assertions.assertThrows(ExecutionException.class,
                () -> Deployer.waitForSerialization(failed, () -> false, "test-query-id"));
        Assertions.assertSame(cause, exception.getCause());
    }

    @Test
    public void testInterruptionPreserved() {
        Future<Void> pending = new CompletableFuture<>() {
            @Override
            public Void get(long timeout, TimeUnit unit) throws InterruptedException {
                throw new InterruptedException("interrupted serializer waiter");
            }
        };
        Assertions.assertThrows(InterruptedException.class,
                () -> Deployer.waitForSerialization(pending, () -> false, "test-query-id"));
    }
}
