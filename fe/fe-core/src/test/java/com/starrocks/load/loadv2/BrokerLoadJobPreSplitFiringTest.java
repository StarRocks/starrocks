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

package com.starrocks.load.loadv2;

import com.starrocks.alter.reshard.presplit.BrokerLoadPreSplitHook;
import com.starrocks.alter.reshard.presplit.PreSplitProfile;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.load.BrokerFileGroup;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.ast.BrokerDesc;
import com.starrocks.thrift.TBrokerFileStatus;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

/**
 * Direct coverage for {@link BrokerLoadJob#firePreSplitHooks} — the
 * package-private hook-firing helper extracted from {@code createLoadingTask}
 * so the persisted-opt-out + bindScope + per-table delegation can be
 * exercised without standing up the full {@code BrokerLoadJob} fixture.
 */
public class BrokerLoadJobPreSplitFiringTest {

    private final PreSplitProfile preSplitProfile = new PreSplitProfile();

    @Test
    public void testEmptyInputsSkipsEverything() {
        ConnectContext context = Mockito.mock(ConnectContext.class);
        Database db = Mockito.mock(Database.class);
        BrokerDesc brokerDesc = Mockito.mock(BrokerDesc.class);
        ComputeResource computeResource = Mockito.mock(ComputeResource.class);

        try (MockedStatic<BrokerLoadPreSplitHook> hookStatic =
                     Mockito.mockStatic(BrokerLoadPreSplitHook.class)) {
            BrokerLoadJob.firePreSplitHooks(
                    context, db, brokerDesc, computeResource, List.of(), Map.of(), () -> false, preSplitProfile,
                    /*partialUpdate*/ false);

            hookStatic.verifyNoInteractions();
            verifyNoInteractions(context);
        }
    }

    @Test
    public void testSingleInputFiresHookWithoutPersistedOptOut() {
        ConnectContext context = Mockito.mock(ConnectContext.class);
        SessionVariable sessionVariable = Mockito.mock(SessionVariable.class);
        Mockito.when(context.getSessionVariable()).thenReturn(sessionVariable);
        ConnectContext.ScopeGuard scopeGuard = Mockito.mock(ConnectContext.ScopeGuard.class);
        Mockito.when(context.bindScope()).thenReturn(scopeGuard);

        Database db = Mockito.mock(Database.class);
        BrokerDesc brokerDesc = Mockito.mock(BrokerDesc.class);
        ComputeResource computeResource = Mockito.mock(ComputeResource.class);
        OlapTable targetTable = Mockito.mock(OlapTable.class);
        List<BrokerFileGroup> fileGroups = List.of(Mockito.mock(BrokerFileGroup.class));
        List<List<TBrokerFileStatus>> fileStatuses = List.of(List.of());
        BrokerLoadJob.PreSplitHookInput input =
                new BrokerLoadJob.PreSplitHookInput(targetTable, fileGroups, fileStatuses);

        try (MockedStatic<BrokerLoadPreSplitHook> hookStatic =
                     Mockito.mockStatic(BrokerLoadPreSplitHook.class)) {
            BrokerLoadJob.firePreSplitHooks(
                    context, db, brokerDesc, computeResource, List.of(input), Map.of(), () -> false, preSplitProfile,
                    /*partialUpdate*/ false);

            // No persisted value → nothing resolved for the hook, which falls back to the
            // session it runs under.
            verifyNoInteractions(sessionVariable);
            // Hook fired once, against the load's bound context.
            verify(context, times(1)).bindScope();
            hookStatic.verify(() -> BrokerLoadPreSplitHook.maybeRunPreSplit(
                    eq(context), eq(db), eq(targetTable), eq(brokerDesc),
                    eq(fileGroups), eq(fileStatuses), eq(computeResource), any(), eq(preSplitProfile),
                    isNull(), eq(false), eq(false)));
        }
    }

    @Test
    public void testPersistedOptOutFalseHandedToHookWithoutTouchingTheSubmitterSession() {
        ConnectContext context = Mockito.mock(ConnectContext.class);
        SessionVariable sessionVariable = Mockito.mock(SessionVariable.class);
        Mockito.when(context.getSessionVariable()).thenReturn(sessionVariable);
        ConnectContext.ScopeGuard scopeGuard = Mockito.mock(ConnectContext.ScopeGuard.class);
        Mockito.when(context.bindScope()).thenReturn(scopeGuard);

        Database db = Mockito.mock(Database.class);
        BrokerDesc brokerDesc = Mockito.mock(BrokerDesc.class);
        ComputeResource computeResource = Mockito.mock(ComputeResource.class);
        BrokerLoadJob.PreSplitHookInput input = new BrokerLoadJob.PreSplitHookInput(
                Mockito.mock(OlapTable.class), List.of(), List.of());

        try (MockedStatic<BrokerLoadPreSplitHook> hookStatic =
                     Mockito.mockStatic(BrokerLoadPreSplitHook.class)) {
            BrokerLoadJob.firePreSplitHooks(
                    context, db, brokerDesc, computeResource,
                    List.of(input),
                    Map.of(SessionVariable.ENABLE_TABLET_PRE_SPLIT, "false"), () -> false, preSplitProfile,
                    /*partialUpdate*/ false);

            // The submit-time opt-out reaches the hook as a value. It must NOT be written back
            // onto the context: outside an FE failover that context is the submitter's own live
            // session, so writing it would undo a SET the user issued after submitting.
            verifyNoInteractions(sessionVariable);
            hookStatic.verify(() -> BrokerLoadPreSplitHook.maybeRunPreSplit(
                    any(), any(), any(), any(), any(), any(), any(), any(), eq(preSplitProfile),
                    eq(Boolean.FALSE), eq(false), eq(false)));
        }
    }

    @Test
    public void testPersistedOptInSurvivesASessionThatOptedOutAfterSubmitting() {
        // The direction that made the old write-back visible to users: the load was accepted with
        // pre-split on, the submitter then SET it off in the same session. The job keeps deciding
        // with its own snapshot, and the session it borrows is left alone.
        ConnectContext context = Mockito.mock(ConnectContext.class);
        SessionVariable sessionVariable = Mockito.mock(SessionVariable.class);
        Mockito.when(context.getSessionVariable()).thenReturn(sessionVariable);
        Mockito.when(sessionVariable.isEnableTabletPreSplit()).thenReturn(false);
        ConnectContext.ScopeGuard scopeGuard = Mockito.mock(ConnectContext.ScopeGuard.class);
        Mockito.when(context.bindScope()).thenReturn(scopeGuard);

        Database db = Mockito.mock(Database.class);
        BrokerDesc brokerDesc = Mockito.mock(BrokerDesc.class);
        ComputeResource computeResource = Mockito.mock(ComputeResource.class);
        BrokerLoadJob.PreSplitHookInput input = new BrokerLoadJob.PreSplitHookInput(
                Mockito.mock(OlapTable.class), List.of(), List.of());

        try (MockedStatic<BrokerLoadPreSplitHook> hookStatic =
                     Mockito.mockStatic(BrokerLoadPreSplitHook.class)) {
            BrokerLoadJob.firePreSplitHooks(
                    context, db, brokerDesc, computeResource,
                    List.of(input),
                    Map.of(SessionVariable.ENABLE_TABLET_PRE_SPLIT, "true"), () -> false, preSplitProfile,
                    /*partialUpdate*/ false);

            verify(sessionVariable, never()).setEnableTabletPreSplit(Mockito.anyBoolean());
            hookStatic.verify(() -> BrokerLoadPreSplitHook.maybeRunPreSplit(
                    any(), any(), any(), any(), any(), any(), any(), any(), eq(preSplitProfile),
                    eq(Boolean.TRUE), eq(false), eq(false)));
        }
    }

    @Test
    public void testMultipleInputsFireHookPerTable() {
        ConnectContext context = Mockito.mock(ConnectContext.class);
        SessionVariable sessionVariable = Mockito.mock(SessionVariable.class);
        Mockito.when(context.getSessionVariable()).thenReturn(sessionVariable);
        ConnectContext.ScopeGuard scopeGuard = Mockito.mock(ConnectContext.ScopeGuard.class);
        Mockito.when(context.bindScope()).thenReturn(scopeGuard);

        Database db = Mockito.mock(Database.class);
        BrokerDesc brokerDesc = Mockito.mock(BrokerDesc.class);
        ComputeResource computeResource = Mockito.mock(ComputeResource.class);
        BrokerLoadJob.PreSplitHookInput firstInput = new BrokerLoadJob.PreSplitHookInput(
                Mockito.mock(OlapTable.class), List.of(), List.of());
        BrokerLoadJob.PreSplitHookInput secondInput = new BrokerLoadJob.PreSplitHookInput(
                Mockito.mock(OlapTable.class), List.of(), List.of());

        try (MockedStatic<BrokerLoadPreSplitHook> hookStatic =
                     Mockito.mockStatic(BrokerLoadPreSplitHook.class)) {
            BrokerLoadJob.firePreSplitHooks(
                    context, db, brokerDesc, computeResource,
                    List.of(firstInput, secondInput), Map.of(), () -> false, preSplitProfile, /*partialUpdate*/ false);

            hookStatic.verify(() -> BrokerLoadPreSplitHook.maybeRunPreSplit(
                    any(), any(), any(), any(), any(), any(), any(), any(), eq(preSplitProfile), isNull(),
                    eq(false), eq(false)), times(2));
        }
    }

    @Test
    public void testShouldAbortShortCircuitsOuterLoopBetweenTables() {
        // Cancel-aware outer loop: shouldAbort starts false (first table fires)
        // and flips true after table 1. firePreSplitHooks must NOT call the
        // hook for table 2 — the outer-loop guard exits before the next
        // iteration.
        ConnectContext context = Mockito.mock(ConnectContext.class);
        SessionVariable sessionVariable = Mockito.mock(SessionVariable.class);
        Mockito.when(context.getSessionVariable()).thenReturn(sessionVariable);
        ConnectContext.ScopeGuard scopeGuard = Mockito.mock(ConnectContext.ScopeGuard.class);
        Mockito.when(context.bindScope()).thenReturn(scopeGuard);

        Database db = Mockito.mock(Database.class);
        BrokerDesc brokerDesc = Mockito.mock(BrokerDesc.class);
        ComputeResource computeResource = Mockito.mock(ComputeResource.class);
        BrokerLoadJob.PreSplitHookInput firstInput = new BrokerLoadJob.PreSplitHookInput(
                Mockito.mock(OlapTable.class), List.of(), List.of());
        BrokerLoadJob.PreSplitHookInput secondInput = new BrokerLoadJob.PreSplitHookInput(
                Mockito.mock(OlapTable.class), List.of(), List.of());

        java.util.concurrent.atomic.AtomicBoolean abort = new java.util.concurrent.atomic.AtomicBoolean(false);
        try (MockedStatic<BrokerLoadPreSplitHook> hookStatic =
                     Mockito.mockStatic(BrokerLoadPreSplitHook.class)) {
            // After the first per-table hook fires, flip abort so the outer
            // loop short-circuits before invoking the second table's hook.
            hookStatic.when(() -> BrokerLoadPreSplitHook.maybeRunPreSplit(
                    any(), any(), any(), any(), any(), any(), any(), any(), eq(preSplitProfile), isNull(),
                    eq(false), eq(false)))
                    .thenAnswer(invocation -> {
                        abort.set(true);
                        return null;
                    });

            BrokerLoadJob.firePreSplitHooks(
                    context, db, brokerDesc, computeResource,
                    List.of(firstInput, secondInput), Map.of(), abort::get, preSplitProfile, /*partialUpdate*/ false);

            // Only the first table's hook fires; the outer-loop guard prevents
            // the second table from invoking the hook at all.
            hookStatic.verify(() -> BrokerLoadPreSplitHook.maybeRunPreSplit(
                    any(), any(), any(), any(), any(), any(), any(), any(), eq(preSplitProfile), isNull(),
                    eq(false), eq(false)), times(1));
        }
    }

    @Test
    public void testPartialUpdateIsHandedToTheHook() {
        ConnectContext context = Mockito.mock(ConnectContext.class);
        ConnectContext.ScopeGuard scopeGuard = Mockito.mock(ConnectContext.ScopeGuard.class);
        Mockito.when(context.bindScope()).thenReturn(scopeGuard);

        Database db = Mockito.mock(Database.class);
        BrokerDesc brokerDesc = Mockito.mock(BrokerDesc.class);
        ComputeResource computeResource = Mockito.mock(ComputeResource.class);
        OlapTable targetTable = Mockito.mock(OlapTable.class);
        List<BrokerFileGroup> fileGroups = List.of(Mockito.mock(BrokerFileGroup.class));
        List<List<TBrokerFileStatus>> fileStatuses = List.of(List.of());
        BrokerLoadJob.PreSplitHookInput input =
                new BrokerLoadJob.PreSplitHookInput(targetTable, fileGroups, fileStatuses);

        try (MockedStatic<BrokerLoadPreSplitHook> hookStatic =
                     Mockito.mockStatic(BrokerLoadPreSplitHook.class)) {
            BrokerLoadJob.firePreSplitHooks(
                    context, db, brokerDesc, computeResource, List.of(input), Map.of(), () -> false, preSplitProfile,
                    /*partialUpdate*/ true);

            hookStatic.verify(() -> BrokerLoadPreSplitHook.maybeRunPreSplit(
                    eq(context), eq(db), eq(targetTable), eq(brokerDesc),
                    eq(fileGroups), eq(fileStatuses), eq(computeResource), any(), eq(preSplitProfile),
                    isNull(), eq(true), eq(false)));
        }
    }

    @Test
    public void testUnrestrictedAndPartitionNamedInputsDeclineOnce() {
        // One data description loads the whole table, another names partition 20001: the unrestricted task
        // writes 20001 too, so the two inputs would be sampled apart for the same partition.
        OlapTable table = tableWithId(10001L);
        BrokerLoadJob.PreSplitHookInput firstInput = inputNaming(table, null);
        BrokerLoadJob.PreSplitHookInput secondInput = inputNaming(table, List.of(20001L));

        try (MockedStatic<BrokerLoadPreSplitHook> hookStatic =
                     Mockito.mockStatic(BrokerLoadPreSplitHook.class)) {
            BrokerLoadJob.firePreSplitHooks(
                    boundContext(), Mockito.mock(Database.class), Mockito.mock(BrokerDesc.class),
                    Mockito.mock(ComputeResource.class), List.of(firstInput, secondInput), Map.of(), () -> false,
                    preSplitProfile, /*partialUpdate*/ false);

            hookStatic.verify(() -> BrokerLoadPreSplitHook.maybeRunPreSplit(
                    any(), any(), any(), any(), eq(firstInput.fileGroups()), any(), any(), any(), eq(preSplitProfile),
                    isNull(), eq(false), eq(true)), times(1));
            hookStatic.verify(() -> BrokerLoadPreSplitHook.maybeRunPreSplit(
                    any(), any(), any(), any(), any(), any(), any(), any(), any(), any(), anyBoolean(), anyBoolean()),
                    times(1));
        }
    }

    @Test
    public void testDisjointPartitionNamedInputsFireIndependently() {
        OlapTable table = tableWithId(10001L);

        try (MockedStatic<BrokerLoadPreSplitHook> hookStatic =
                     Mockito.mockStatic(BrokerLoadPreSplitHook.class)) {
            BrokerLoadJob.firePreSplitHooks(
                    boundContext(), Mockito.mock(Database.class), Mockito.mock(BrokerDesc.class),
                    Mockito.mock(ComputeResource.class),
                    List.of(inputNaming(table, List.of(20001L)), inputNaming(table, List.of(20002L))), Map.of(),
                    () -> false, preSplitProfile, /*partialUpdate*/ false);

            hookStatic.verify(() -> BrokerLoadPreSplitHook.maybeRunPreSplit(
                    any(), any(), any(), any(), any(), any(), any(), any(), eq(preSplitProfile), isNull(),
                    eq(false), eq(false)), times(2));
        }
    }

    private static ConnectContext boundContext() {
        ConnectContext context = Mockito.mock(ConnectContext.class);
        Mockito.when(context.bindScope()).thenReturn(Mockito.mock(ConnectContext.ScopeGuard.class));
        return context;
    }

    private static OlapTable tableWithId(long tableId) {
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.getId()).thenReturn(tableId);
        return table;
    }

    /** One input of {@code table} whose single file group names {@code partitionIds} (null: none). */
    private static BrokerLoadJob.PreSplitHookInput inputNaming(OlapTable table, List<Long> partitionIds) {
        BrokerFileGroup fileGroup = Mockito.mock(BrokerFileGroup.class);
        Mockito.when(fileGroup.getPartitionIds()).thenReturn(partitionIds);
        return new BrokerLoadJob.PreSplitHookInput(table, List.of(fileGroup), List.of(List.of()));
    }
}
