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

package com.starrocks.alter.reshard.presplit;

import com.starrocks.alter.reshard.TabletReshardJob;
import com.starrocks.alter.reshard.TabletReshardUtils;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.catalog.PartitionType;
import com.starrocks.catalog.TableFunctionTable;
import com.starrocks.common.Config;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.load.BrokerFileGroup;
import com.starrocks.metric.MetricRepo;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.LeaderLease;
import com.starrocks.sql.analyzer.AlterTableClauseAnalyzer;
import com.starrocks.sql.analyzer.AnalyzerUtils;
import com.starrocks.sql.ast.AddPartitionClause;
import com.starrocks.sql.ast.BrokerDesc;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.PartitionDesc;
import com.starrocks.sql.ast.PartitionRef;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.thrift.TBrokerFileStatus;
import com.starrocks.type.DateType;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.starrocks.alter.reshard.presplit.PresplitTestSupport.bigintColumn;
import static com.starrocks.alter.reshard.presplit.PresplitTestSupport.bigintTuple;
import static com.starrocks.alter.reshard.presplit.PresplitTestSupport.brokerFileStatus;
import static com.starrocks.alter.reshard.presplit.PresplitTestSupport.jsonResultBatch;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.when;

/**
 * Unit tests for the shared {@link PreSplitFlow} core extracted from the
 * per-load-kind entry hooks. The methods under test are package-private, so the
 * tests call them directly (no reflection). {@link LoadKind#INSERT_FROM_FILES}
 * is used as the representative kind; the flow itself is load-kind-agnostic
 * past the {@code Prepared} bundle.
 *
 * <p>Coverage mirrors the per-hook tests' Mockito patterns
 * ({@link InsertPreSplitHookFilesPartitionedTest}): {@code MockedStatic} on
 * {@link TabletPreSplitCoordinator} / {@link PreSplitTargets} /
 * {@link PartitionSampleGrouper} / {@link DefaultPreSplitPipeline} and a
 * {@code MockedConstruction<ReservoirSampler>} for the direct data-tier
 * sampler.
 */
public class PreSplitFlowTest {

    private boolean savedConfigInsertFromFiles;

    @BeforeEach
    public void setUp() {
        savedConfigInsertFromFiles = Config.enable_tablet_pre_split_for_insert_from_files;
        Config.enable_tablet_pre_split_for_insert_from_files = true;
    }

    @AfterEach
    public void tearDown() {
        Config.enable_tablet_pre_split_for_insert_from_files = savedConfigInsertFromFiles;
    }

    // ---------- dispatch routing ----------

    @Test
    public void dispatchRoutesUnpartitionedToSingle() {
        // Unpartitioned target -> single-partition flow -> submitAsynchronously runs,
        // submitForPartitionsCombined never.
        Database database = mock(Database.class);
        OlapTable table = mockTable(/*partitioned*/ false, /*automatic*/ false);
        PreSplitFlow.Prepared prepared = preparedFor(mock(ScanContext.class));

        try (MockedStatic<TabletReshardUtils> reshardUtils = PresplitTestSupport.stubComputeNodeCount(1);
                MockedStatic<PreSplitTargets> targets = Mockito.mockStatic(PreSplitTargets.class);
                MockedStatic<DefaultPreSplitPipeline> pipelineStatic =
                        Mockito.mockStatic(DefaultPreSplitPipeline.class);
                MockedStatic<TabletPreSplitCoordinator> coordinator =
                        Mockito.mockStatic(TabletPreSplitCoordinator.class)) {
            stubEligibleTarget(targets, database, table);
            stubPipelineFactory(pipelineStatic);
            coordinator.when(() -> TabletPreSplitCoordinator.submitAsynchronously(
                            any(), any(), anyLong(), any(), any(), any(), anyInt(), any()))
                    .thenReturn(new PreSplitOutcome.Skipped(SkipReason.NO_USEFUL_CUTS));

            PreSplitFlow.dispatch(database, table, prepared, LoadKind.INSERT_FROM_FILES,
                    () -> false, mock(ConnectContext.class));

            coordinator.verify(() -> TabletPreSplitCoordinator.submitAsynchronously(
                    any(), any(), anyLong(), any(), any(), any(), anyInt(), any()), times(1));
            coordinator.verify(() -> TabletPreSplitCoordinator.submitForPartitionsCombined(
                    any(), any(), anyList(), anyInt(), any(), any(), any()), never());
        }
    }

    @Test
    public void dispatchSkipsUnpartitionedTargetWithExplicitPartitionScope() {
        // INSERT INTO <unpartitioned> PARTITION(x) reaches this hook BEFORE analysis has had a
        // chance to reject an x that does not exist. The single-partition flow cannot honor a
        // scope, so without this gate a statement that goes on to fail would still have split the
        // table's only real partition.
        Database database = mock(Database.class);
        OlapTable table = mockTable(/*partitioned*/ false, /*automatic*/ false);
        PreSplitFlow.Prepared prepared = preparedFor(mock(ScanContext.class));
        InsertStmt insertStmt = mock(InsertStmt.class);
        when(insertStmt.isSpecifyPartitionNames()).thenReturn(true);
        when(insertStmt.getTargetPartitionNames()).thenReturn(
                new PartitionRef(List.of("no_such_partition"), false, NodePosition.ZERO));

        try (MockedStatic<TabletReshardUtils> reshardUtils = PresplitTestSupport.stubComputeNodeCount(1);
                MockedStatic<PreSplitTargets> targets = Mockito.mockStatic(PreSplitTargets.class);
                MockedStatic<DefaultPreSplitPipeline> pipelineStatic =
                        Mockito.mockStatic(DefaultPreSplitPipeline.class);
                MockedStatic<TabletPreSplitCoordinator> coordinator =
                        Mockito.mockStatic(TabletPreSplitCoordinator.class)) {
            stubEligibleTarget(targets, database, table);
            stubPipelineFactory(pipelineStatic);

            PreSplitFlow.dispatch(database, table, prepared, LoadKind.INSERT_FROM_TABLE,
                    () -> false, mock(ConnectContext.class),
                    PreSplitPartitionScope.fromInsert(insertStmt));

            coordinator.verifyNoInteractions();
        }
    }

    @Test
    public void dispatchStillRoutesUnpartitionedTargetWithoutScopeToSingle() {
        // Guards the gate above from over-reaching: a bare INSERT into the same unpartitioned
        // table carries no scope and must keep pre-splitting exactly as it did before.
        Database database = mock(Database.class);
        OlapTable table = mockTable(/*partitioned*/ false, /*automatic*/ false);
        PreSplitFlow.Prepared prepared = preparedFor(mock(ScanContext.class));
        InsertStmt insertStmt = mock(InsertStmt.class);
        when(insertStmt.isSpecifyPartitionNames()).thenReturn(false);

        try (MockedStatic<TabletReshardUtils> reshardUtils = PresplitTestSupport.stubComputeNodeCount(1);
                MockedStatic<PreSplitTargets> targets = Mockito.mockStatic(PreSplitTargets.class);
                MockedStatic<DefaultPreSplitPipeline> pipelineStatic =
                        Mockito.mockStatic(DefaultPreSplitPipeline.class);
                MockedStatic<TabletPreSplitCoordinator> coordinator =
                        Mockito.mockStatic(TabletPreSplitCoordinator.class)) {
            stubEligibleTarget(targets, database, table);
            stubPipelineFactory(pipelineStatic);
            coordinator.when(() -> TabletPreSplitCoordinator.submitAsynchronously(
                            any(), any(), anyLong(), any(), any(), any(), anyInt(), any()))
                    .thenReturn(new PreSplitOutcome.Skipped(SkipReason.NO_USEFUL_CUTS));

            PreSplitFlow.dispatch(database, table, prepared, LoadKind.INSERT_FROM_TABLE,
                    () -> false, mock(ConnectContext.class),
                    PreSplitPartitionScope.fromInsert(insertStmt));

            coordinator.verify(() -> TabletPreSplitCoordinator.submitAsynchronously(
                    any(), any(), anyLong(), any(), any(), any(), anyInt(), any()), times(1));
        }
    }

    @Test
    public void dispatchRoutesPartitionedAutomaticToMulti() {
        // Partitioned + supportedAutomaticPartition() == TRUE -> multi-partition flow ->
        // submitForPartitionsCombined runs, submitAsynchronously never.
        Database database = mock(Database.class);
        when(database.getId()).thenReturn(7L);
        OlapTable table = mockTable(/*partitioned*/ true, /*automatic*/ true);
        PreSplitFlow.Prepared prepared = preparedFor(mock(ScanContext.class));
        SampleSet samples = new SampleSet(List.of(), List.of(), Estimates.ZERO);

        try (MockedStatic<TabletReshardUtils> reshardUtils = PresplitTestSupport.stubComputeNodeCount(1);
                MockedStatic<PartitionSampleGrouper> grouper = Mockito.mockStatic(PartitionSampleGrouper.class);
                MockedStatic<TabletPreSplitCoordinator> coordinator =
                        Mockito.mockStatic(TabletPreSplitCoordinator.class);
                MockedConstruction<ReservoirSampler> ignored = Mockito.mockConstruction(ReservoirSampler.class,
                        (sampler, ctx) -> when(sampler.sample(any(SampleRequest.class))).thenReturn(samples))) {
            grouper.when(() -> PartitionSampleGrouper.group(
                            any(SampleSet.class), any(OlapTable.class), any(ConnectContext.class),
                            anyLong(), anyLong(), any()))
                    .thenReturn(List.of(mock(PartitionSamples.class)));
            coordinator.when(() -> TabletPreSplitCoordinator.submitForPartitionsCombined(
                            any(), any(), anyList(), anyInt(), any(), any(), any()))
                    .thenReturn(new PreSplitOutcome.Skipped(SkipReason.NO_USEFUL_CUTS));

            PreSplitFlow.dispatch(database, table, prepared, LoadKind.INSERT_FROM_FILES,
                    () -> false, mock(ConnectContext.class));

            coordinator.verify(() -> TabletPreSplitCoordinator.submitForPartitionsCombined(
                    any(), any(), anyList(), anyInt(), any(), any(), any()), times(1));
            coordinator.verify(() -> TabletPreSplitCoordinator.submitAsynchronously(
                    any(), any(), anyLong(), any(), any(), any(), anyInt(), any()), never());
        }
    }

    @Test
    public void dynamicOverwriteRoutesThroughTemporaryPartitionFlow() {
        Database database = mock(Database.class);
        when(database.getId()).thenReturn(7L);
        OlapTable table = mockTable(/*partitioned*/ true, /*automatic*/ true);
        PreSplitFlow.Prepared prepared = preparedFor(mock(ScanContext.class));
        SampleSet samples = new SampleSet(List.of(), List.of(), Estimates.ZERO);

        try (MockedStatic<TabletReshardUtils> reshardUtils = PresplitTestSupport.stubComputeNodeCount(1);
                MockedStatic<PartitionSampleGrouper> grouper = Mockito.mockStatic(PartitionSampleGrouper.class);
                MockedStatic<TabletPreSplitCoordinator> coordinator =
                        Mockito.mockStatic(TabletPreSplitCoordinator.class);
                MockedConstruction<ReservoirSampler> ignored = Mockito.mockConstruction(ReservoirSampler.class,
                        (sampler, ctx) -> when(sampler.sample(any(SampleRequest.class))).thenReturn(samples))) {
            grouper.when(() -> PartitionSampleGrouper.groupTemporary(
                            any(SampleSet.class), any(OlapTable.class), any(ConnectContext.class),
                            anyLong(), anyLong(), any(), eq(42L)))
                    .thenReturn(List.of(mock(PartitionSamples.class)));
            coordinator.when(() -> TabletPreSplitCoordinator.submitForTemporaryPartitionsCombined(
                            any(), any(), anyList(), anyInt(), any(), any(), any(), eq(42L)))
                    .thenReturn(new PreSplitOutcome.Skipped(SkipReason.NO_USEFUL_CUTS));

            PreSplitFlow.runDynamicOverwriteFlow(database, table, prepared, LoadKind.INSERT_FROM_TABLE,
                    () -> false, mock(ConnectContext.class), 42L);

            grouper.verify(() -> PartitionSampleGrouper.groupTemporary(
                    any(SampleSet.class), eq(table), any(ConnectContext.class),
                    eq(7L), anyLong(), any(), eq(42L)), times(1));
            coordinator.verify(() -> TabletPreSplitCoordinator.submitForTemporaryPartitionsCombined(
                    eq(database), eq(table), anyList(), anyInt(), any(), any(), any(), eq(42L)), times(1));
            coordinator.verify(() -> TabletPreSplitCoordinator.submitForPartitionsCombined(
                    any(), any(), anyList(), anyInt(), any(), any(), any()), never());
        }
    }

    @Test
    public void staticOverwriteRoutesThroughExistingTemporaryPartitionFlow() {
        Database database = mock(Database.class);
        when(database.getId()).thenReturn(7L);
        OlapTable table = mockTable(/*partitioned*/ true, /*automatic*/ true);
        PreSplitFlow.Prepared prepared = preparedFor(mock(ScanContext.class));
        SampleSet samples = new SampleSet(List.of(), List.of(), new Estimates(1234L, 0L));
        PreSplitPartitionScope scope = PreSplitPartitionScope.staticOverwrite(
                List.of("p1"), List.of("p1_job"));

        try (MockedStatic<TabletReshardUtils> reshardUtils = PresplitTestSupport.stubComputeNodeCount(1);
                MockedStatic<PartitionSampleGrouper> grouper = Mockito.mockStatic(PartitionSampleGrouper.class);
                MockedStatic<TabletPreSplitCoordinator> coordinator =
                        Mockito.mockStatic(TabletPreSplitCoordinator.class);
                MockedConstruction<ReservoirSampler> ignored = Mockito.mockConstruction(ReservoirSampler.class,
                        (sampler, ctx) -> when(sampler.sample(any(SampleRequest.class))).thenReturn(samples))) {
            grouper.when(() -> PartitionSampleGrouper.groupSpecified(
                            any(SampleSet.class), any(OlapTable.class), any(ConnectContext.class),
                            anyLong(), eq(1234L), any(), eq(scope)))
                    .thenReturn(List.of(mock(PartitionSamples.class)));
            coordinator.when(() -> TabletPreSplitCoordinator.submitForExistingTemporaryPartitionsCombined(
                            any(), any(), anyList(), anyInt(), any(), any(), any()))
                    .thenReturn(new PreSplitOutcome.Skipped(SkipReason.NO_USEFUL_CUTS));

            PreSplitFlow.runStaticOverwriteFlow(database, table, prepared, LoadKind.INSERT_FROM_TABLE,
                    () -> false, mock(ConnectContext.class), scope);

            coordinator.verify(() -> TabletPreSplitCoordinator.submitForExistingTemporaryPartitionsCombined(
                    eq(database), eq(table), anyList(), anyInt(), any(), any(), any()), times(1));
            coordinator.verify(() -> TabletPreSplitCoordinator.submitForPartitionsCombined(
                    any(), any(), anyList(), anyInt(), any(), any(), any()), never());
        }
    }

    // ---------- pre-split floor before sampling ----------

    @Test
    public void aSmallLoadIntoAPopulatedPartitionReportsInputTooSmall() {
        Database database = mock(Database.class);
        OlapTable table = mockTable(/*partitioned*/ false, /*automatic*/ false);
        long floor = TabletPreSplitCoordinator.preSplitFloorBytes(table);
        PreSplitFlow.Prepared prepared = preparedWithBytes(floor - 1);
        PreSplitProfile profile = new PreSplitProfile();

        try (MockedStatic<TabletReshardUtils> reshardUtils = PresplitTestSupport.stubComputeNodeCount(1);
                MockedStatic<PreSplitTargets> targets = Mockito.mockStatic(PreSplitTargets.class);
                MockedStatic<DefaultPreSplitPipeline> pipelineStatic =
                        Mockito.mockStatic(DefaultPreSplitPipeline.class);
                MockedStatic<TabletPreSplitCoordinator> coordinator = coordinatorWithRealFloor(
                        new PreSplitOutcome.Skipped(SkipReason.PARTITION_NOT_EMPTY))) {
            stubEligibleTarget(targets, database, table);
            stubPipelineFactory(pipelineStatic);
            targets.when(() -> PreSplitTargets.isEmptyPartition(any(), any())).thenReturn(false);

            try (PreSplitProfile.Scope attempt =
                         PreSplitProfile.startAttempt(profile, LoadKind.INSERT_FROM_FILES)) {
                PreSplitFlow.dispatch(database, table, prepared, LoadKind.INSERT_FROM_FILES,
                        () -> false, mock(ConnectContext.class));
            }

            coordinator.verify(() -> TabletPreSplitCoordinator.submitAsynchronously(
                    any(), any(), anyLong(), any(), any(), any(), anyInt(), any()), never());
            pipelineStatic.verify(() -> DefaultPreSplitPipeline.forLoadKind(
                    any(), any(), any(), anyLong(), any(), any(), anyBoolean()), never());
        }
        Assertions.assertEquals("SKIPPED: INPUT_TOO_SMALL", profile.toRuntimeProfile().getInfoString("Outcomes"));
        Assertions.assertEquals(floor - 1,
                profile.toRuntimeProfile().getCounter(PreSplitProfile.ESTIMATED_INPUT_BYTES).getValue());
    }

    @Test
    public void singleFlowSamplesALoadAtTheFloor() {
        Database database = mock(Database.class);
        OlapTable table = mockTable(/*partitioned*/ false, /*automatic*/ false);
        long floor = TabletPreSplitCoordinator.preSplitFloorBytes(table);
        PreSplitFlow.Prepared prepared = preparedWithBytes(floor);

        try (MockedStatic<TabletReshardUtils> reshardUtils = PresplitTestSupport.stubComputeNodeCount(1);
                MockedStatic<PreSplitTargets> targets = Mockito.mockStatic(PreSplitTargets.class);
                MockedStatic<DefaultPreSplitPipeline> pipelineStatic =
                        Mockito.mockStatic(DefaultPreSplitPipeline.class);
                MockedStatic<TabletPreSplitCoordinator> coordinator = coordinatorWithRealFloor(
                        new PreSplitOutcome.Skipped(SkipReason.NO_USEFUL_CUTS))) {
            stubEligibleTarget(targets, database, table);
            stubPipelineFactory(pipelineStatic);

            PreSplitFlow.dispatch(database, table, prepared, LoadKind.INSERT_FROM_FILES,
                    () -> false, mock(ConnectContext.class));

            pipelineStatic.verify(() -> DefaultPreSplitPipeline.forLoadKind(
                    any(), any(), any(), anyLong(), any(), any(), anyBoolean()), times(1));
            coordinator.verify(() -> TabletPreSplitCoordinator.submitAsynchronously(
                    any(), any(), anyLong(), any(), any(), any(), anyInt(), any()), times(1));
        }
    }

    @Test
    public void aLoadOfUnknownSizeStillSamples() throws Exception {
        Database database = mock(Database.class);
        when(database.getId()).thenReturn(7L);
        OlapTable single = mockTable(/*partitioned*/ false, /*automatic*/ false);
        OlapTable multi = mockTable(/*partitioned*/ true, /*automatic*/ true);
        PreSplitFlow.Prepared prepared = preparedWithBytes(0L);
        SampleSet samples = new SampleSet(List.of(), List.of(), Estimates.ZERO);

        try (MockedStatic<TabletReshardUtils> reshardUtils = PresplitTestSupport.stubComputeNodeCount(1);
                MockedStatic<PreSplitTargets> targets = Mockito.mockStatic(PreSplitTargets.class);
                MockedStatic<DefaultPreSplitPipeline> pipelineStatic =
                        Mockito.mockStatic(DefaultPreSplitPipeline.class);
                MockedStatic<PartitionSampleGrouper> grouper = Mockito.mockStatic(PartitionSampleGrouper.class);
                MockedStatic<TabletPreSplitCoordinator> coordinator = coordinatorWithRealFloor(
                        new PreSplitOutcome.Skipped(SkipReason.NO_USEFUL_CUTS));
                MockedConstruction<ReservoirSampler> sampler = Mockito.mockConstruction(ReservoirSampler.class,
                        (mockSampler, ctx) -> when(mockSampler.sample(any(SampleRequest.class))).thenReturn(samples))) {
            stubEligibleTarget(targets, database, single);
            stubPipelineFactory(pipelineStatic);
            grouper.when(() -> PartitionSampleGrouper.group(
                            any(SampleSet.class), any(OlapTable.class), any(ConnectContext.class),
                            anyLong(), anyLong(), any()))
                    .thenReturn(List.of(mock(PartitionSamples.class)));

            PreSplitFlow.dispatch(database, single, prepared, LoadKind.INSERT_FROM_FILES,
                    () -> false, mock(ConnectContext.class));
            pipelineStatic.verify(() -> DefaultPreSplitPipeline.forLoadKind(
                    any(), any(), any(), anyLong(), any(), any(), anyBoolean()), times(1));

            PreSplitFlow.dispatch(database, multi, prepared, LoadKind.INSERT_FROM_FILES,
                    () -> false, mock(ConnectContext.class));
            Assertions.assertEquals(1, sampler.constructed().size());
            Mockito.verify(sampler.constructed().get(0), times(1)).sample(any(SampleRequest.class));
        }
    }

    @Test
    public void multiFlowSkipsALoadBelowTheFloorBeforeSampling() {
        Database database = mock(Database.class);
        when(database.getId()).thenReturn(7L);
        OlapTable table = mockTable(/*partitioned*/ true, /*automatic*/ true);
        long floor = TabletPreSplitCoordinator.preSplitFloorBytes(table);
        PreSplitFlow.Prepared prepared = preparedWithBytes(floor - 1);
        PreSplitProfile profile = new PreSplitProfile();

        try (MockedStatic<TabletReshardUtils> reshardUtils = PresplitTestSupport.stubComputeNodeCount(1);
                MockedStatic<PartitionSampleGrouper> grouper = Mockito.mockStatic(PartitionSampleGrouper.class);
                MockedStatic<TabletPreSplitCoordinator> coordinator = coordinatorWithRealFloor(
                        new PreSplitOutcome.Skipped(SkipReason.NO_USEFUL_CUTS));
                MockedConstruction<ReservoirSampler> sampler = Mockito.mockConstruction(ReservoirSampler.class)) {
            try (PreSplitProfile.Scope attempt =
                         PreSplitProfile.startAttempt(profile, LoadKind.INSERT_FROM_FILES)) {
                PreSplitFlow.dispatch(database, table, prepared, LoadKind.INSERT_FROM_FILES,
                        () -> false, mock(ConnectContext.class));
            }

            Assertions.assertTrue(sampler.constructed().isEmpty());
            grouper.verifyNoInteractions();
            coordinator.verify(() -> TabletPreSplitCoordinator.submitForPartitionsCombined(
                    any(), any(), anyList(), anyInt(), any(), any(), any()), never());
        }
        Assertions.assertEquals(floor - 1,
                profile.toRuntimeProfile().getCounter(PreSplitProfile.ESTIMATED_INPUT_BYTES).getValue());
    }

    @Test
    public void multiFlowSamplesAStaleEstimateBelowTheFloor() throws Exception {
        // The same load as above, but its estimate may predate its source's latest load: it is sampled, and
        // each predicted partition carries the mark to the coordinator's per-partition floor check.
        Database database = mock(Database.class);
        when(database.getId()).thenReturn(7L);
        OlapTable table = mockTable(/*partitioned*/ true, /*automatic*/ true);
        long floor = TabletPreSplitCoordinator.preSplitFloorBytes(table);
        PreSplitFlow.Prepared prepared = new PreSplitFlow.Prepared(mock(ScanContext.class),
                List.of(bigintColumn("sort_col")), List.of(), floor - 1, mock(ComputeResource.class), List.of(),
                /*sessionPreSplitEnabled*/ null, /*estimateMayBeStale*/ true);
        SampleSet samples = new SampleSet(List.of(), List.of(), new Estimates(floor - 1, 1L));
        PartitionSamples group = new PartitionSamples(List.of("v1"), "p1", /*existsInCatalog*/ true,
                11L, 22L, /*analyzedClause*/ null, List.of(), floor - 1);
        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<PartitionSamples>> groups = ArgumentCaptor.forClass(List.class);

        try (MockedStatic<TabletReshardUtils> reshardUtils = PresplitTestSupport.stubComputeNodeCount(1);
                MockedStatic<PartitionSampleGrouper> grouper = Mockito.mockStatic(PartitionSampleGrouper.class);
                MockedStatic<TabletPreSplitCoordinator> coordinator = coordinatorWithRealFloor(
                        new PreSplitOutcome.Skipped(SkipReason.NO_USEFUL_CUTS));
                MockedConstruction<ReservoirSampler> sampler = Mockito.mockConstruction(ReservoirSampler.class,
                        (mockSampler, ctx) -> when(mockSampler.sample(any(SampleRequest.class))).thenReturn(samples))) {
            grouper.when(() -> PartitionSampleGrouper.group(
                            any(SampleSet.class), any(OlapTable.class), any(ConnectContext.class),
                            anyLong(), anyLong(), any()))
                    .thenReturn(List.of(group));

            PreSplitFlow.dispatch(database, table, prepared, LoadKind.INSERT_FROM_TABLE,
                    () -> false, mock(ConnectContext.class));

            Assertions.assertEquals(1, sampler.constructed().size());
            Mockito.verify(sampler.constructed().get(0), times(1)).sample(any(SampleRequest.class));
            coordinator.verify(() -> TabletPreSplitCoordinator.submitForPartitionsCombined(
                    any(), any(), groups.capture(), anyInt(), any(), any(), any()), times(1));
            Assertions.assertEquals(1, groups.getValue().size());
            Assertions.assertTrue(groups.getValue().get(0).estimateMayBeStale());
            Assertions.assertEquals(floor - 1, groups.getValue().get(0).estimatedBytes());
        }
    }

    @Test
    public void dynamicOverwriteIsHeldToTheFloor() {
        Database database = mock(Database.class);
        when(database.getId()).thenReturn(7L);
        OlapTable table = mockTable(/*partitioned*/ true, /*automatic*/ true);
        long floor = TabletPreSplitCoordinator.preSplitFloorBytes(table);
        PreSplitFlow.Prepared prepared = preparedWithBytes(floor - 1);

        try (MockedStatic<TabletReshardUtils> reshardUtils = PresplitTestSupport.stubComputeNodeCount(1);
                MockedStatic<PartitionSampleGrouper> grouper = Mockito.mockStatic(PartitionSampleGrouper.class);
                MockedStatic<TabletPreSplitCoordinator> coordinator = coordinatorWithRealFloor(
                        new PreSplitOutcome.Skipped(SkipReason.NO_USEFUL_CUTS));
                MockedConstruction<ReservoirSampler> sampler = Mockito.mockConstruction(ReservoirSampler.class)) {
            PreSplitFlow.runDynamicOverwriteFlow(database, table, prepared, LoadKind.INSERT_FROM_TABLE,
                    () -> false, mock(ConnectContext.class), 42L);

            Assertions.assertTrue(sampler.constructed().isEmpty());
            coordinator.verify(() -> TabletPreSplitCoordinator.submitForTemporaryPartitionsCombined(
                    any(), any(), anyList(), anyInt(), any(), any(), any(), anyLong()), never());
        }
    }

    @Test
    public void staticOverwriteIsHeldToTheFloor() {
        Database database = mock(Database.class);
        when(database.getId()).thenReturn(7L);
        OlapTable table = mockTable(/*partitioned*/ true, /*automatic*/ true);
        long floor = TabletPreSplitCoordinator.preSplitFloorBytes(table);
        PreSplitFlow.Prepared prepared = preparedWithBytes(floor - 1);
        PreSplitPartitionScope scope = PreSplitPartitionScope.staticOverwrite(
                List.of("p1"), List.of("p1_job"));

        try (MockedStatic<TabletReshardUtils> reshardUtils = PresplitTestSupport.stubComputeNodeCount(1);
                MockedStatic<PartitionSampleGrouper> grouper = Mockito.mockStatic(PartitionSampleGrouper.class);
                MockedStatic<TabletPreSplitCoordinator> coordinator = coordinatorWithRealFloor(
                        new PreSplitOutcome.Skipped(SkipReason.NO_USEFUL_CUTS));
                MockedConstruction<ReservoirSampler> sampler = Mockito.mockConstruction(ReservoirSampler.class)) {
            PreSplitFlow.runStaticOverwriteFlow(database, table, prepared, LoadKind.INSERT_FROM_TABLE,
                    () -> false, mock(ConnectContext.class), scope);

            Assertions.assertTrue(sampler.constructed().isEmpty());
            coordinator.verify(() -> TabletPreSplitCoordinator.submitForExistingTemporaryPartitionsCombined(
                    any(), any(), anyList(), anyInt(), any(), any(), any()), never());
        }
    }

    @ParameterizedTest
    @CsvSource({"false, false, 0", "false, true, 0", "true, false, 1000", "true, true, 0"})
    public void aFilteredSampleWithoutHitsEndsAsGrouperEmpty(
            boolean withRollup, boolean anyRowReturned, long expectedSampledBytes) throws Exception {
        TableFunctionTable sourceTable = Mockito.mock(TableFunctionTable.class);
        when(sourceTable.getProperties()).thenReturn(Map.of("path", "s3://b/c/a.parquet", "format", "parquet"));
        when(sourceTable.loadFileList()).thenReturn(List.of(brokerFileStatus("s3://b/c/a.parquet", 1000L)));
        ComputeResource computeResource = mock(ComputeResource.class);
        InsertFromFilesScanContext scanContext = new InsertFromFilesScanContext(sourceTable, computeResource, "UTC",
                Map.of("sort_key", "sort_key", "sort_key2", "sort_key2", "dt", "dt"), "`sort_key` > 5");
        List<SecondaryIndexSpec> rollups = withRollup
                ? List.of(new SecondaryIndexSpec(2L, List.of(bigintColumn("sort_key2"))))
                : List.of();
        PreSplitFlow.Prepared prepared = new PreSplitFlow.Prepared(scanContext, List.of(bigintColumn("sort_key")),
                List.of(new Column("dt", DateType.DATE)), /*estimatedBytes*/ 0L, computeResource, rollups);
        // One filtered-out row of full arity: sort key, rollup key, partition value, hit flag 0.
        String nonHitRow = withRollup ? "{\"data\":[1,1,\"2026-09-10\",0]}" : "{\"data\":[1,\"2026-09-10\",0]}";
        InsertFromFilesSampleSubqueryExecutor executor = new InsertFromFilesSampleSubqueryExecutor(
                (sql, resource, timeoutSeconds) -> anyRowReturned
                        ? List.of(jsonResultBatch(nonHitRow))
                        : List.of());
        Database database = mock(Database.class);
        when(database.getId()).thenReturn(7L);
        OlapTable table = mockTable(/*partitioned*/ true, /*automatic*/ true);
        PreSplitProfile profile = new PreSplitProfile();

        try (MockedStatic<TabletReshardUtils> reshardUtils = PresplitTestSupport.stubComputeNodeCount(1);
                MockedStatic<DefaultPreSplitPipeline> pipelineStatic =
                        Mockito.mockStatic(DefaultPreSplitPipeline.class, Mockito.CALLS_REAL_METHODS);
                MockedStatic<PartitionSampleGrouper> grouper =
                        Mockito.mockStatic(PartitionSampleGrouper.class, Mockito.CALLS_REAL_METHODS);
                MockedStatic<PreSplitMetrics> metrics =
                        Mockito.mockStatic(PreSplitMetrics.class, Mockito.CALLS_REAL_METHODS)) {
            pipelineStatic.when(() -> DefaultPreSplitPipeline.sampleSubqueryExecutorFor(LoadKind.INSERT_FROM_FILES))
                    .thenReturn(executor);
            try (PreSplitProfile.Scope attempt =
                         PreSplitProfile.startAttempt(profile, LoadKind.INSERT_FROM_FILES)) {
                PreSplitFlow.dispatch(database, table, prepared, LoadKind.INSERT_FROM_FILES,
                        () -> false, mock(ConnectContext.class));
            }

            grouper.verify(() -> PartitionSampleGrouper.group(
                    any(SampleSet.class), eq(table), any(ConnectContext.class),
                    eq(7L), eq(expectedSampledBytes), any()), times(1));
            metrics.verify(() -> PreSplitMetrics.recordEligibilitySkip(SkipReason.INPUT_TOO_SMALL), never());
        }
        Assertions.assertEquals("SKIPPED: GROUPER_EMPTY", profile.toRuntimeProfile().getInfoString("Outcomes"));
    }

    @Test
    public void staticOverwriteOfManualRangeTargetRoutesThroughExistingTemporaryPartitionFlow() {
        runStaticOverwriteOfNonAutomaticTarget(PartitionType.RANGE, 1, 0);
    }

    @Test
    public void staticOverwriteOfListTargetIsStillSkipped() {
        runStaticOverwriteOfNonAutomaticTarget(PartitionType.LIST, 0, 0);
    }

    private void runStaticOverwriteOfNonAutomaticTarget(PartitionType type, int expectedExisting,
                                                        int expectedPreCreating) {
        Database database = mock(Database.class);
        when(database.getId()).thenReturn(7L);
        OlapTable table = mockTable(/*partitioned*/ true, /*automatic*/ false);
        when(table.getPartitionInfo().getType()).thenReturn(type);
        PreSplitFlow.Prepared prepared = preparedFor(mock(ScanContext.class));
        SampleSet samples = new SampleSet(List.of(), List.of(), new Estimates(1234L, 0L));
        PreSplitPartitionScope scope = PreSplitPartitionScope.staticOverwrite(
                List.of("p1"), List.of("p1_job"));

        try (MockedStatic<TabletReshardUtils> reshardUtils = PresplitTestSupport.stubComputeNodeCount(1);
                MockedStatic<PartitionSampleGrouper> grouper = Mockito.mockStatic(PartitionSampleGrouper.class);
                MockedStatic<TabletPreSplitCoordinator> coordinator =
                        Mockito.mockStatic(TabletPreSplitCoordinator.class);
                MockedConstruction<ReservoirSampler> ignored = Mockito.mockConstruction(ReservoirSampler.class,
                        (sampler, ctx) -> when(sampler.sample(any(SampleRequest.class))).thenReturn(samples))) {
            grouper.when(() -> PartitionSampleGrouper.isManualRangePartitioned(any(OlapTable.class)))
                    .thenCallRealMethod();
            grouper.when(() -> PartitionSampleGrouper.groupSpecified(
                            any(SampleSet.class), any(OlapTable.class), any(ConnectContext.class),
                            anyLong(), eq(1234L), any(), eq(scope)))
                    .thenReturn(List.of(mock(PartitionSamples.class)));
            coordinator.when(() -> TabletPreSplitCoordinator.submitForExistingTemporaryPartitionsCombined(
                            any(), any(), anyList(), anyInt(), any(), any(), any()))
                    .thenReturn(new PreSplitOutcome.Skipped(SkipReason.NO_USEFUL_CUTS));

            PreSplitFlow.runStaticOverwriteFlow(database, table, prepared, LoadKind.INSERT_FROM_TABLE,
                    () -> false, mock(ConnectContext.class), scope);

            coordinator.verify(() -> TabletPreSplitCoordinator.submitForExistingTemporaryPartitionsCombined(
                    any(), any(), anyList(), anyInt(), any(), any(), any()), times(expectedExisting));
            coordinator.verify(() -> TabletPreSplitCoordinator.submitForPartitionsCombined(
                    any(), any(), anyList(), anyInt(), any(), any(), any()), times(expectedPreCreating));
        }
    }

    @Test
    public void dynamicOverwriteWaitUsesOriginalAdmissionLease() {
        // A new leader may already exist by wait start; the dynamic route must carry the
        // submitted job's original admission lease into the separate layout-ready wait.
        Database database = mock(Database.class);
        when(database.getId()).thenReturn(7L);
        OlapTable table = mockTable(/*partitioned*/ true, /*automatic*/ true);
        PreSplitFlow.Prepared prepared = preparedFor(mock(ScanContext.class));
        SampleSet samples = new SampleSet(List.of(), List.of(), Estimates.ZERO);
        TabletReshardJob combinedJob = mock(TabletReshardJob.class);
        LeaderLease original = new LeaderLease(7L, 11L);
        when(combinedJob.getAdmissionLease()).thenReturn(original);

        try (MockedStatic<TabletReshardUtils> reshardUtils = PresplitTestSupport.stubComputeNodeCount(1);
                MockedStatic<PartitionSampleGrouper> grouper = Mockito.mockStatic(PartitionSampleGrouper.class);
                MockedStatic<TabletPreSplitCoordinator> coordinator =
                        Mockito.mockStatic(TabletPreSplitCoordinator.class);
                MockedConstruction<ReservoirSampler> ignored = Mockito.mockConstruction(ReservoirSampler.class,
                        (sampler, ctx) -> when(sampler.sample(any(SampleRequest.class))).thenReturn(samples))) {
            grouper.when(() -> PartitionSampleGrouper.groupTemporary(
                            any(SampleSet.class), any(OlapTable.class), any(ConnectContext.class),
                            anyLong(), anyLong(), any(), eq(42L)))
                    .thenReturn(List.of(mock(PartitionSamples.class)));
            coordinator.when(() -> TabletPreSplitCoordinator.submitForTemporaryPartitionsCombined(
                            any(), any(), anyList(), anyInt(), any(), any(), any(), eq(42L)))
                    .thenReturn(new PreSplitOutcome.SubmittedCombined(combinedJob, List.of()));

            PreSplitFlow.runDynamicOverwriteFlow(database, table, prepared, LoadKind.INSERT_FROM_TABLE,
                    () -> false, mock(ConnectContext.class), 42L);

            coordinator.verify(() -> TabletPreSplitCoordinator.awaitCombinedJobLayoutReadyAllowingFallback(
                    any(), eq(table), eq(combinedJob), any(), eq(original)), times(1));
        }
    }

    @Test
    public void dynamicOverwriteFlowSkipsIneligibleTargets() {
        // Same automatic-partition gate as dispatch(), plus the transaction-id guard: a dynamic
        // overwrite names its temporary partitions after the transaction, so there is nothing to
        // pre-create without one.
        Database database = mock(Database.class);
        when(database.getId()).thenReturn(7L);
        PreSplitFlow.Prepared prepared = preparedFor(mock(ScanContext.class));

        record Case(String name, OlapTable table, long txnId) {
        }
        List<Case> cases = List.of(
                new Case("unpartitioned", mockTable(false, true), 42L),
                new Case("manually partitioned", mockTable(true, false), 42L),
                new Case("no overwrite transaction", mockTable(true, true), 0L));

        for (Case testCase : cases) {
            try (MockedStatic<TabletReshardUtils> reshardUtils = PresplitTestSupport.stubComputeNodeCount(1);
                    MockedStatic<PartitionSampleGrouper> grouper = Mockito.mockStatic(PartitionSampleGrouper.class);
                    MockedStatic<TabletPreSplitCoordinator> coordinator =
                            Mockito.mockStatic(TabletPreSplitCoordinator.class)) {
                PreSplitFlow.runDynamicOverwriteFlow(database, testCase.table(), prepared,
                        LoadKind.INSERT_FROM_TABLE, () -> false, mock(ConnectContext.class), testCase.txnId());

                grouper.verifyNoInteractions();
                coordinator.verifyNoInteractions();
            }
        }
    }

    @Test
    public void dispatchSkipsManuallyPartitioned() {
        // Partitioned + supportedAutomaticPartition() returns false and not plain RANGE (a manual
        // list or expression-range target) -> the partitioning gate skips before either submit.
        //
        // The full multi-partition scaffolding (CN-count, sampler, grouper) is wired even
        // though the gate should short-circuit before any of it runs. This is deliberate:
        // were the gate ever removed, the flow would progress all the way to
        // submitForPartitionsCombined and FAIL on the never() verification below — a clean
        // regression signal — instead of NPE-ing inside computeNodeCount on uninitialized
        // global state.
        Database database = mock(Database.class);
        when(database.getId()).thenReturn(7L);
        OlapTable table = mockTable(/*partitioned*/ true, /*automatic*/ false);
        PreSplitFlow.Prepared prepared = preparedFor(mock(ScanContext.class));
        SampleSet samples = new SampleSet(List.of(), List.of(), Estimates.ZERO);

        try (MockedStatic<TabletReshardUtils> reshardUtils = PresplitTestSupport.stubComputeNodeCount(1);
                MockedStatic<PartitionSampleGrouper> grouper = Mockito.mockStatic(PartitionSampleGrouper.class);
                MockedStatic<TabletPreSplitCoordinator> coordinator =
                        Mockito.mockStatic(TabletPreSplitCoordinator.class);
                MockedConstruction<ReservoirSampler> ignored = Mockito.mockConstruction(ReservoirSampler.class,
                        (sampler, ctx) -> when(sampler.sample(any(SampleRequest.class))).thenReturn(samples))) {
            grouper.when(() -> PartitionSampleGrouper.group(
                            any(SampleSet.class), any(OlapTable.class), any(ConnectContext.class),
                            anyLong(), anyLong(), any()))
                    .thenReturn(List.of(mock(PartitionSamples.class)));

            PreSplitFlow.dispatch(database, table, prepared, LoadKind.INSERT_FROM_FILES,
                    () -> false, mock(ConnectContext.class));

            coordinator.verify(() -> TabletPreSplitCoordinator.submitAsynchronously(
                    any(), any(), anyLong(), any(), any(), any(), anyInt(), any()), never());
            coordinator.verify(() -> TabletPreSplitCoordinator.submitForPartitionsCombined(
                    any(), any(), anyList(), anyInt(), any(), any(), any()), never());
        }
    }

    @Test
    public void dispatchManualRangeWithoutEmptyPartitionSkipsBeforeSampling() {
        // A manual RANGE target whose reachable partitions all hold rows cannot be split, so the flow
        // must not pay for a source sample only to drop every group afterwards.
        Database database = mock(Database.class);
        when(database.getId()).thenReturn(7L);
        OlapTable table = mockTable(/*partitioned*/ true, /*automatic*/ false);
        PreSplitFlow.Prepared prepared = preparedFor(mock(ScanContext.class));

        try (MockedStatic<TabletReshardUtils> reshardUtils = PresplitTestSupport.stubComputeNodeCount(1);
                MockedStatic<PartitionSampleGrouper> grouper = Mockito.mockStatic(PartitionSampleGrouper.class);
                MockedStatic<TabletPreSplitCoordinator> coordinator =
                        Mockito.mockStatic(TabletPreSplitCoordinator.class);
                MockedConstruction<ReservoirSampler> sampler = Mockito.mockConstruction(ReservoirSampler.class)) {
            grouper.when(() -> PartitionSampleGrouper.isManualRangePartitioned(table)).thenReturn(true);
            grouper.when(() -> PartitionSampleGrouper.hasEmptySingleTabletPartition(eq(7L), eq(table), any()))
                    .thenReturn(false);

            PreSplitFlow.dispatch(database, table, prepared, LoadKind.INSERT_FROM_FILES,
                    () -> false, mock(ConnectContext.class));

            Assertions.assertTrue(sampler.constructed().isEmpty(), "no sample without an empty partition");
            coordinator.verifyNoInteractions();
        }
    }

    @Test
    public void dispatchManualRangeRoutesToExistingPartitionsCombinedSubmit() {
        // A manual RANGE target with a freshly added (empty) partition takes the multi-partition flow
        // and the combined submit for existing real partitions.
        Database database = mock(Database.class);
        when(database.getId()).thenReturn(7L);
        OlapTable table = mockTable(/*partitioned*/ true, /*automatic*/ false);
        PreSplitFlow.Prepared prepared = preparedFor(mock(ScanContext.class));
        SampleSet samples = new SampleSet(List.of(), List.of(), Estimates.ZERO);
        TabletReshardJob combinedJob = mock(TabletReshardJob.class);

        try (MockedStatic<TabletReshardUtils> reshardUtils = PresplitTestSupport.stubComputeNodeCount(1);
                MockedStatic<PartitionSampleGrouper> grouper = Mockito.mockStatic(PartitionSampleGrouper.class);
                MockedStatic<TabletPreSplitCoordinator> coordinator =
                        Mockito.mockStatic(TabletPreSplitCoordinator.class);
                MockedConstruction<ReservoirSampler> ignored = Mockito.mockConstruction(ReservoirSampler.class,
                        (sampler, ctx) -> when(sampler.sample(any(SampleRequest.class))).thenReturn(samples))) {
            grouper.when(() -> PartitionSampleGrouper.isManualRangePartitioned(table)).thenReturn(true);
            grouper.when(() -> PartitionSampleGrouper.hasEmptySingleTabletPartition(eq(7L), eq(table), any()))
                    .thenReturn(true);
            grouper.when(() -> PartitionSampleGrouper.group(
                            any(SampleSet.class), eq(table), any(ConnectContext.class), anyLong(), anyLong(), any()))
                    .thenReturn(List.of(mock(PartitionSamples.class)));
            coordinator.when(() -> TabletPreSplitCoordinator.submitForPartitionsCombined(
                            any(), eq(table), anyList(), anyInt(), any(), any(), any()))
                    .thenReturn(new PreSplitOutcome.SubmittedCombined(combinedJob, List.of()));

            PreSplitFlow.dispatch(database, table, prepared, LoadKind.INSERT_FROM_FILES,
                    () -> false, mock(ConnectContext.class));

            coordinator.verify(() -> TabletPreSplitCoordinator.submitForPartitionsCombined(
                    any(), eq(table), anyList(), anyInt(), any(), any(), any()), times(1));
            coordinator.verify(() -> TabletPreSplitCoordinator.awaitCombinedJobAllowingFallback(
                    any(), eq(table), eq(combinedJob), any()), times(1));
        }
    }

    @Test
    public void dispatchInsertFromTableWithRollupRoutesToMultiPartitionFlow() {
        // INSERT-from-table with a rollup is no longer descoped: an automatic-partition target
        // routes to the multi-partition flow, which constructs the data-tier sampler and groups.
        Database database = mock(Database.class);
        when(database.getId()).thenReturn(7L);
        OlapTable table = mockTable(/*partitioned*/ true, /*automatic*/ true);
        PreSplitFlow.Prepared prepared = preparedFor(mock(ScanContext.class));
        SampleSet samples = new SampleSet(List.of(), List.of(), Estimates.ZERO);

        try (MockedStatic<TabletReshardUtils> reshardUtils = PresplitTestSupport.stubComputeNodeCount(1);
                MockedStatic<PartitionSampleGrouper> grouper = Mockito.mockStatic(PartitionSampleGrouper.class);
                MockedStatic<TabletPreSplitCoordinator> coordinator =
                        Mockito.mockStatic(TabletPreSplitCoordinator.class);
                MockedConstruction<ReservoirSampler> sampler = Mockito.mockConstruction(ReservoirSampler.class,
                        (mock, ctx) -> when(mock.sample(any(SampleRequest.class))).thenReturn(samples))) {
            grouper.when(() -> PartitionSampleGrouper.group(
                            any(SampleSet.class), any(OlapTable.class), any(ConnectContext.class),
                            anyLong(), anyLong(), any()))
                    .thenReturn(List.of());

            PreSplitFlow.dispatch(database, table, prepared, LoadKind.INSERT_FROM_TABLE,
                    () -> false, mock(ConnectContext.class));

            Assertions.assertEquals(1, sampler.constructed().size(),
                    "INSERT-from-table with a rollup must reach the data-tier sampler");
            grouper.verify(() -> PartitionSampleGrouper.group(
                    any(SampleSet.class), any(OlapTable.class), any(ConnectContext.class),
                    anyLong(), anyLong(), any()), times(1));
        }
    }

    // ---------- single-partition flow await ----------

    @Test
    public void singleFlowAwaitsOnSubmitted() {
        // submitAsynchronously returns Submitted -> awaitFinishedAllowingFallback invoked
        // once, threading through the passed shouldAbort supplier.
        Database database = mock(Database.class);
        OlapTable table = mockTable(/*partitioned*/ false, /*automatic*/ false);
        PreSplitFlow.Prepared prepared = preparedFor(mock(ScanContext.class));

        PreSplitPipeline.PreparedReshardJob preparedJob = mock(PreSplitPipeline.PreparedReshardJob.class);
        BooleanSupplierMarker shouldAbort = new BooleanSupplierMarker();

        try (MockedStatic<TabletReshardUtils> reshardUtils = PresplitTestSupport.stubComputeNodeCount(1);
                MockedStatic<PreSplitTargets> targets = Mockito.mockStatic(PreSplitTargets.class);
                MockedStatic<DefaultPreSplitPipeline> pipelineStatic =
                        Mockito.mockStatic(DefaultPreSplitPipeline.class);
                MockedStatic<TabletPreSplitCoordinator> coordinator =
                        Mockito.mockStatic(TabletPreSplitCoordinator.class)) {
            stubEligibleTarget(targets, database, table);
            DefaultPreSplitPipeline pipeline = stubPipelineFactory(pipelineStatic);
            coordinator.when(() -> TabletPreSplitCoordinator.submitAsynchronously(
                            any(), any(), anyLong(), any(), any(), any(), anyInt(), any()))
                    .thenReturn(new PreSplitOutcome.Submitted(preparedJob));

            PreSplitFlow.runSinglePartitionFlow(database, table, prepared,
                    LoadKind.INSERT_FROM_FILES, shouldAbort);

            coordinator.verify(() -> TabletPreSplitCoordinator.awaitFinishedAllowingFallback(
                    eq(LoadKind.INSERT_FROM_FILES), eq(table), eq(pipeline), eq(preparedJob), eq(shouldAbort)),
                    times(1));
        }
    }

    @Test
    public void singleFlowSkipsWhenNoEligibleTarget() {
        // PreSplitTargets.findEligibleTarget returns null -> the guard short-circuits
        // before the pipeline factory and the coordinator: no submit, no await.
        Database database = mock(Database.class);
        OlapTable table = mockTable(/*partitioned*/ false, /*automatic*/ false);
        PreSplitFlow.Prepared prepared = preparedFor(mock(ScanContext.class));

        try (MockedStatic<PreSplitTargets> targets = Mockito.mockStatic(PreSplitTargets.class);
                MockedStatic<TabletPreSplitCoordinator> coordinator =
                        Mockito.mockStatic(TabletPreSplitCoordinator.class)) {
            targets.when(() -> PreSplitTargets.findEligibleTarget(database, table)).thenReturn(null);

            PreSplitFlow.runSinglePartitionFlow(database, table, prepared,
                    LoadKind.INSERT_FROM_FILES, () -> false);

            coordinator.verify(() -> TabletPreSplitCoordinator.submitAsynchronously(
                    any(), any(), anyLong(), any(), any(), any(), anyInt(), any()), never());
            coordinator.verify(() -> TabletPreSplitCoordinator.awaitFinishedAllowingFallback(
                    any(), any(), any(), any(), any()), never());
        }
    }

    @Test
    public void singleFlowInsertFromTableWithRollupProceeds() {
        // INSERT-from-table with a resolved base+rollup index set is no longer skipped:
        // the single-partition flow builds the pipeline and submits.
        Database database = mock(Database.class);
        OlapTable table = mockTable(/*partitioned*/ false, /*automatic*/ false);
        PreSplitFlow.Prepared prepared = preparedFor(mock(ScanContext.class));

        try (MockedStatic<TabletReshardUtils> reshardUtils = PresplitTestSupport.stubComputeNodeCount(1);
                MockedStatic<PreSplitTargets> targets = Mockito.mockStatic(PreSplitTargets.class);
                MockedStatic<DefaultPreSplitPipeline> pipelineStatic =
                        Mockito.mockStatic(DefaultPreSplitPipeline.class);
                MockedStatic<TabletPreSplitCoordinator> coordinator =
                        Mockito.mockStatic(TabletPreSplitCoordinator.class)) {
            stubEligibleTargetWithRollup(targets, database, table);
            stubPipelineFactory(pipelineStatic);
            coordinator.when(() -> TabletPreSplitCoordinator.submitAsynchronously(
                            any(), any(), anyLong(), any(), any(), any(), anyInt(), any()))
                    .thenReturn(new PreSplitOutcome.Skipped(SkipReason.SAMPLE_FAILED));

            PreSplitFlow.runSinglePartitionFlow(database, table, prepared,
                    LoadKind.INSERT_FROM_TABLE, () -> false);

            coordinator.verify(() -> TabletPreSplitCoordinator.submitAsynchronously(
                    any(), any(), anyLong(), any(), any(), any(), anyInt(), any()), times(1));
        }
    }

    // ---------- multi-partition flow await ----------

    @Test
    public void multiFlowAwaitsCombinedOnSubmitted() {
        // submitForPartitionsCombined returns SubmittedCombined -> awaitCombinedJobAllowingFallback
        // invoked once on the combined job, threading through the passed shouldAbort supplier.
        Database database = mock(Database.class);
        when(database.getId()).thenReturn(7L);
        OlapTable table = mockTable(/*partitioned*/ true, /*automatic*/ true);
        PreSplitFlow.Prepared prepared = preparedFor(mock(ScanContext.class));
        SampleSet samples = new SampleSet(List.of(), List.of(), Estimates.ZERO);
        TabletReshardJob combinedJob = mock(TabletReshardJob.class);
        BooleanSupplierMarker shouldAbort = new BooleanSupplierMarker();

        try (MockedStatic<TabletReshardUtils> reshardUtils = PresplitTestSupport.stubComputeNodeCount(1);
                MockedStatic<PartitionSampleGrouper> grouper = Mockito.mockStatic(PartitionSampleGrouper.class);
                MockedStatic<TabletPreSplitCoordinator> coordinator =
                        Mockito.mockStatic(TabletPreSplitCoordinator.class);
                MockedConstruction<ReservoirSampler> ignored = Mockito.mockConstruction(ReservoirSampler.class,
                        (sampler, ctx) -> when(sampler.sample(any(SampleRequest.class))).thenReturn(samples))) {
            grouper.when(() -> PartitionSampleGrouper.group(
                            any(SampleSet.class), any(OlapTable.class), any(ConnectContext.class),
                            anyLong(), anyLong(), any()))
                    .thenReturn(List.of(mock(PartitionSamples.class)));
            coordinator.when(() -> TabletPreSplitCoordinator.submitForPartitionsCombined(
                            any(), any(), anyList(), anyInt(), any(), any(), any()))
                    .thenReturn(new PreSplitOutcome.SubmittedCombined(combinedJob, List.of()));

            PreSplitFlow.runMultiPartitionFlow(database, table, prepared,
                    LoadKind.INSERT_FROM_FILES, shouldAbort, mock(ConnectContext.class));

            coordinator.verify(() -> TabletPreSplitCoordinator.awaitCombinedJobAllowingFallback(
                    eq(LoadKind.INSERT_FROM_FILES), eq(table), eq(combinedJob), eq(shouldAbort)), times(1));
        }
    }

    @Test
    public void brokerLoadSingleFlowWaitsOnlyForTheLayout() {
        // Broker Load begins its transaction after the hook, so it waits for the new layout, not for CLEANING to end.
        Database database = mock(Database.class);
        OlapTable table = mockTable(/*partitioned*/ false, /*automatic*/ false);
        PreSplitFlow.Prepared prepared = preparedFor(mock(ScanContext.class));
        TabletReshardJob reshardJob = mock(TabletReshardJob.class);
        LeaderLease admissionLease = new LeaderLease(7L, 11L);
        when(reshardJob.getAdmissionLease()).thenReturn(admissionLease);
        PreSplitPipeline.PreparedReshardJob preparedJob = new PreSplitPipeline.PreparedReshardJob(reshardJob);
        BooleanSupplierMarker shouldAbort = new BooleanSupplierMarker();

        try (MockedStatic<TabletReshardUtils> reshardUtils = PresplitTestSupport.stubComputeNodeCount(1);
                MockedStatic<PreSplitTargets> targets = Mockito.mockStatic(PreSplitTargets.class);
                MockedStatic<DefaultPreSplitPipeline> pipelineStatic =
                        Mockito.mockStatic(DefaultPreSplitPipeline.class);
                MockedStatic<TabletPreSplitCoordinator> coordinator =
                        Mockito.mockStatic(TabletPreSplitCoordinator.class)) {
            stubEligibleTarget(targets, database, table);
            stubPipelineFactory(pipelineStatic);
            coordinator.when(() -> TabletPreSplitCoordinator.submitAsynchronously(
                            any(), any(), anyLong(), any(), any(), any(), anyInt(), any()))
                    .thenReturn(new PreSplitOutcome.Submitted(preparedJob));

            PreSplitFlow.runSinglePartitionFlow(database, table, prepared, LoadKind.BROKER_LOAD, shouldAbort);

            coordinator.verify(() -> TabletPreSplitCoordinator.awaitCombinedJobLayoutReadyAllowingFallback(
                    eq(LoadKind.BROKER_LOAD), eq(table), eq(reshardJob), eq(shouldAbort), eq(admissionLease)),
                    times(1));
            coordinator.verify(() -> TabletPreSplitCoordinator.awaitFinishedAllowingFallback(
                    any(), any(), any(), any(), any()), never());
        }
    }

    @Test
    public void brokerLoadMultiFlowWaitsOnlyForTheLayout() {
        Database database = mock(Database.class);
        when(database.getId()).thenReturn(7L);
        OlapTable table = mockTable(/*partitioned*/ true, /*automatic*/ true);
        PreSplitFlow.Prepared prepared = preparedFor(mock(ScanContext.class));
        SampleSet samples = new SampleSet(List.of(), List.of(), Estimates.ZERO);
        TabletReshardJob combinedJob = mock(TabletReshardJob.class);
        LeaderLease admissionLease = new LeaderLease(7L, 11L);
        when(combinedJob.getAdmissionLease()).thenReturn(admissionLease);
        BooleanSupplierMarker shouldAbort = new BooleanSupplierMarker();

        try (MockedStatic<TabletReshardUtils> reshardUtils = PresplitTestSupport.stubComputeNodeCount(1);
                MockedStatic<PartitionSampleGrouper> grouper = Mockito.mockStatic(PartitionSampleGrouper.class);
                MockedStatic<TabletPreSplitCoordinator> coordinator =
                        Mockito.mockStatic(TabletPreSplitCoordinator.class);
                MockedConstruction<ReservoirSampler> ignored = Mockito.mockConstruction(ReservoirSampler.class,
                        (sampler, ctx) -> when(sampler.sample(any(SampleRequest.class))).thenReturn(samples))) {
            grouper.when(() -> PartitionSampleGrouper.group(
                            any(SampleSet.class), any(OlapTable.class), any(ConnectContext.class),
                            anyLong(), anyLong(), any()))
                    .thenReturn(List.of(mock(PartitionSamples.class)));
            coordinator.when(() -> TabletPreSplitCoordinator.submitForPartitionsCombined(
                            any(), any(), anyList(), anyInt(), any(), any(), any()))
                    .thenReturn(new PreSplitOutcome.SubmittedCombined(combinedJob, List.of()));

            PreSplitFlow.runMultiPartitionFlow(database, table, prepared,
                    LoadKind.BROKER_LOAD, shouldAbort, mock(ConnectContext.class));

            coordinator.verify(() -> TabletPreSplitCoordinator.awaitCombinedJobLayoutReadyAllowingFallback(
                    eq(LoadKind.BROKER_LOAD), eq(table), eq(combinedJob), eq(shouldAbort), eq(admissionLease)),
                    times(1));
            coordinator.verify(() -> TabletPreSplitCoordinator.awaitCombinedJobAllowingFallback(
                    any(), any(), any(), any()), never());
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void multiPartitionDataTierSizesEachPartitionFromAllOfItsFiles() throws Exception {
        long savedLimit = Config.tablet_pre_split_data_tier_scan_byte_limit;
        int savedMinFiles = Config.tablet_pre_split_data_tier_min_scan_files;
        int savedCap = Config.tablet_pre_split_max_partitions_per_load;
        Config.tablet_pre_split_data_tier_scan_byte_limit = 5L << 30;
        Config.tablet_pre_split_data_tier_min_scan_files = 1;
        Config.tablet_pre_split_max_partitions_per_load = 0;
        try {
            Column dt = new Column("dt", DateType.DATE);
            List<TBrokerFileStatus> files = new ArrayList<>();
            for (int i = 0; i < 2; i++) {
                files.add(brokerFileStatus("s3://bucket/dt=2026-09-10/f" + i + ".parquet", 1L << 30));
            }
            for (int i = 0; i < 8; i++) {
                files.add(brokerFileStatus("s3://bucket/dt=2026-09-11/f" + i + ".parquet", 1L << 30));
            }
            BrokerFileGroup fileGroup = mock(BrokerFileGroup.class);
            when(fileGroup.getFileFormat()).thenReturn("parquet");
            when(fileGroup.getColumnsFromPath()).thenReturn(List.of("dt"));
            BrokerLoadScanContext scanContext = new BrokerLoadScanContext(new BrokerDesc(Map.of()),
                    List.of(fileGroup), List.of(files), mock(ComputeResource.class), "UTC");
            PreSplitFlow.Prepared prepared = new PreSplitFlow.Prepared(scanContext, List.of(bigintColumn("sort_col")),
                    List.of(dt), 10L << 30, mock(ComputeResource.class), List.of());
            // The lighter date keeps a whole file of its two, so it returns more sampled rows than its
            // byte share: 6 rows against 4.
            List<String> rows = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                rows.add("{\"data\":[" + i + ", \"" + (i < 6 ? "2026-09-10" : "2026-09-11") + "\"]}");
            }
            BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                    (sql, computeResource, timeout) -> List.of(jsonResultBatch(rows.toArray(new String[0]))));
            Database database = mock(Database.class);
            OlapTable table = mockTable(/*partitioned*/ true, /*automatic*/ true);
            when(table.getPartitionInfo().getPartitionColumns(any())).thenReturn(List.of(dt));
            ArgumentCaptor<List<PartitionSamples>> groups = ArgumentCaptor.forClass(List.class);

            try (MockedStatic<TabletReshardUtils> reshardUtils = PresplitTestSupport.stubComputeNodeCount(1);
                    MockedStatic<DefaultPreSplitPipeline> pipeline = Mockito.mockStatic(DefaultPreSplitPipeline.class);
                    MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                    MockedConstruction<AlterTableClauseAnalyzer> analyzer =
                            Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                    MockedConstruction<Locker> locker = Mockito.mockConstruction(Locker.class);
                    MockedStatic<TabletPreSplitCoordinator> coordinator =
                            Mockito.mockStatic(TabletPreSplitCoordinator.class)) {
                pipeline.when(() -> DefaultPreSplitPipeline.sampleSubqueryExecutorFor(LoadKind.BROKER_LOAD))
                        .thenReturn(executor);
                stubPartitionName(analyzerUtils, table, "2026-09-10", "p20260910");
                stubPartitionName(analyzerUtils, table, "2026-09-11", "p20260911");
                coordinator.when(() -> TabletPreSplitCoordinator.submitForPartitionsCombined(
                                any(), any(), groups.capture(), anyInt(), any(), any(), any()))
                        .thenReturn(new PreSplitOutcome.Skipped(SkipReason.NO_USEFUL_CUTS));

                PreSplitFlow.runMultiPartitionFlow(database, table, prepared, LoadKind.BROKER_LOAD,
                        () -> false, mock(ConnectContext.class));
            }

            List<PartitionSamples> captured = groups.getValue();
            Assertions.assertEquals(List.of("p20260911", "p20260910"),
                    captured.stream().map(PartitionSamples::partitionName).toList(), "heaviest by bytes first");
            Assertions.assertEquals(List.of(8L << 30, 2L << 30),
                    captured.stream().map(PartitionSamples::estimatedBytes).toList());
        } finally {
            Config.tablet_pre_split_data_tier_scan_byte_limit = savedLimit;
            Config.tablet_pre_split_data_tier_min_scan_files = savedMinFiles;
            Config.tablet_pre_split_max_partitions_per_load = savedCap;
        }
    }

    private static void stubPartitionName(MockedStatic<AnalyzerUtils> analyzerUtils, OlapTable table,
                                          String formattedValue, String partitionName) {
        analyzerUtils.when(() -> AnalyzerUtils.getAddPartitionClauseFromPartitionValues(
                        eq(table), eq(List.of(List.of(formattedValue))), anyBoolean(), any()))
                .thenAnswer(invocation -> {
                    AddPartitionClause clause = new AddPartitionClause(null, null, null, false);
                    PartitionDesc desc = mock(PartitionDesc.class);
                    when(desc.getPartitionName()).thenReturn(partitionName);
                    clause.setResolvedPartitionDescList(List.of(desc));
                    return clause;
                });
    }

    // ---------- runDataTierSampler ----------

    @Test
    public void runDataTierSamplerReturnsSampleSetOnSuccess() {
        // The data-tier sampler succeeds -> the SampleSet is returned unchanged.
        OlapTable table = mockTable(/*partitioned*/ true, /*automatic*/ true);
        PreSplitFlow.Prepared prepared = preparedFor(mock(ScanContext.class));
        SampleSet expected = new SampleSet(List.of(), List.of(), Estimates.ZERO);

        try (MockedConstruction<ReservoirSampler> ignored = Mockito.mockConstruction(ReservoirSampler.class,
                (sampler, ctx) -> when(sampler.sample(any(SampleRequest.class))).thenReturn(expected))) {
            SampleSet result = PreSplitFlow.runDataTierSampler(table, prepared, LoadKind.INSERT_FROM_FILES);
            Assertions.assertSame(expected, result, "successful sample must be returned unchanged");
        }
    }

    @Test
    public void runDataTierSamplerCapsQueryTimeout() {
        // The data-tier sample must be capped at the pre-submit budget. Capture the
        // SampleRequest and assert its query-timeout equals (int) the config seconds.
        long savedTimeout = Config.tablet_pre_split_pre_submit_timeout_seconds;
        Config.tablet_pre_split_pre_submit_timeout_seconds = 123L;
        try {
            OlapTable table = mockTable(/*partitioned*/ true, /*automatic*/ true);
            PreSplitFlow.Prepared prepared = preparedFor(mock(ScanContext.class));
            SampleSet samples = new SampleSet(List.of(), List.of(), Estimates.ZERO);
            ArgumentCaptor<SampleRequest> captor = ArgumentCaptor.forClass(SampleRequest.class);

            try (MockedConstruction<ReservoirSampler> ignored = Mockito.mockConstruction(ReservoirSampler.class,
                    (sampler, ctx) -> when(sampler.sample(captor.capture())).thenReturn(samples))) {
                PreSplitFlow.runDataTierSampler(table, prepared, LoadKind.INSERT_FROM_FILES);

                Assertions.assertEquals(123, captor.getValue().getQueryTimeoutSeconds(),
                        "data-tier sample must be capped at (int) tablet_pre_split_pre_submit_timeout_seconds");
            }
        } finally {
            Config.tablet_pre_split_pre_submit_timeout_seconds = savedTimeout;
        }
    }

    @Test
    public void runDataTierSamplerReturnsNullOnStarRocksException() {
        // StarRocksException from the sampler -> caught, null returned.
        OlapTable table = mockTable(/*partitioned*/ true, /*automatic*/ true);
        PreSplitFlow.Prepared prepared = preparedFor(mock(ScanContext.class));
        PreSplitProfile profile = new PreSplitProfile();

        try (MockedConstruction<ReservoirSampler> ignored = Mockito.mockConstruction(ReservoirSampler.class,
                (sampler, ctx) -> when(sampler.sample(any(SampleRequest.class)))
                        .thenThrow(new StarRocksException("synthetic checked sample failure")))) {
            try (PreSplitProfile.Scope attempt =
                         PreSplitProfile.startAttempt(profile, LoadKind.INSERT_FROM_FILES)) {
                Assertions.assertNull(
                        PreSplitFlow.runDataTierSampler(table, prepared, LoadKind.INSERT_FROM_FILES),
                        "StarRocksException sampler failure must yield null");
            }
        }
        Assertions.assertEquals(DefaultPreSplitPipeline.TIER_LABEL_DATA_TIER,
                profile.toRuntimeProfile().getInfoString("SourceTiers"),
                "a failed sampler must still expose the tier that ran");
        Assertions.assertEquals("SKIPPED: SAMPLE_FAILED", profile.toRuntimeProfile().getInfoString("Outcomes"));
    }

    @Test
    public void runDataTierSamplerRecordsAnUnsupportedSourceAsAnEligibilitySkip() {
        OlapTable table = mockTable(/*partitioned*/ true, /*automatic*/ true);
        PreSplitFlow.Prepared prepared = preparedFor(mock(ScanContext.class));
        PreSplitProfile profile = new PreSplitProfile();

        boolean savedHasInit = MetricRepo.hasInit;
        MetricRepo.hasInit = true;
        try (MockedConstruction<ReservoirSampler> ignored = Mockito.mockConstruction(ReservoirSampler.class,
                (sampler, ctx) -> when(sampler.sample(any(SampleRequest.class))).thenThrow(
                        new PreSplitSourceUnsupportedException(SkipReason.UNSUPPORTED_LOAD_SOURCE, "synthetic")))) {
            long eligibilityBefore = eligibilitySkipped("unsupported_load_source");
            long sampleFailedBefore = samplerFailed("sample_failed");
            try (PreSplitProfile.Scope attempt = PreSplitProfile.startAttempt(profile, LoadKind.BROKER_LOAD)) {
                Assertions.assertNull(PreSplitFlow.runDataTierSampler(table, prepared, LoadKind.BROKER_LOAD));
            }
            Assertions.assertEquals(eligibilityBefore + 1L, eligibilitySkipped("unsupported_load_source"));
            Assertions.assertEquals(sampleFailedBefore, samplerFailed("sample_failed"));
        } finally {
            MetricRepo.hasInit = savedHasInit;
        }
        Assertions.assertEquals("SKIPPED: UNSUPPORTED_LOAD_SOURCE",
                profile.toRuntimeProfile().getInfoString("Outcomes"));
    }

    @Test
    public void brokerBackedBrokerLoadIsAnUnsupportedSourceNotASamplerFailure() {
        OlapTable table = mockTable(/*partitioned*/ true, /*automatic*/ true);
        BrokerFileGroup fileGroup = mock(BrokerFileGroup.class);
        when(fileGroup.getFileFormat()).thenReturn("parquet");
        PreSplitFlow.Prepared prepared = preparedFor(new BrokerLoadScanContext(
                new BrokerDesc("the_broker", Map.of()), List.of(fileGroup),
                List.of(List.of(brokerFileStatus("s3://bucket/a.parquet", 1024L))),
                mock(ComputeResource.class), "UTC"));
        PreSplitProfile profile = new PreSplitProfile();

        boolean savedHasInit = MetricRepo.hasInit;
        MetricRepo.hasInit = true;
        try {
            long eligibilityBefore = eligibilitySkipped("unsupported_load_source");
            long sampleFailedBefore = samplerFailed("sample_failed");
            try (PreSplitProfile.Scope attempt = PreSplitProfile.startAttempt(profile, LoadKind.BROKER_LOAD)) {
                Assertions.assertNull(PreSplitFlow.runDataTierSampler(table, prepared, LoadKind.BROKER_LOAD));
            }
            Assertions.assertEquals(eligibilityBefore + 1L, eligibilitySkipped("unsupported_load_source"));
            Assertions.assertEquals(sampleFailedBefore, samplerFailed("sample_failed"));
        } finally {
            MetricRepo.hasInit = savedHasInit;
        }
    }

    private static long eligibilitySkipped(String label) {
        return MetricRepo.COUNTER_TABLET_PRE_SPLIT_ELIGIBILITY_SKIPPED.getMetric(label).getValue();
    }

    private static long samplerFailed(String label) {
        return MetricRepo.COUNTER_TABLET_PRE_SPLIT_SAMPLER_FAILED.getMetric(label).getValue();
    }

    @Test
    public void runDataTierSamplerReturnsNullOnRuntimeException() {
        // RuntimeException from the sampler -> caught by the second catch arm, null returned.
        OlapTable table = mockTable(/*partitioned*/ true, /*automatic*/ true);
        PreSplitFlow.Prepared prepared = preparedFor(mock(ScanContext.class));

        try (MockedConstruction<ReservoirSampler> ignored = Mockito.mockConstruction(ReservoirSampler.class,
                (sampler, ctx) -> when(sampler.sample(any(SampleRequest.class)))
                        .thenThrow(new RuntimeException("synthetic runtime sample failure")))) {
            Assertions.assertNull(
                    PreSplitFlow.runDataTierSampler(table, prepared, LoadKind.INSERT_FROM_FILES),
                    "RuntimeException sampler failure must yield null");
        }
    }

    @Test
    public void rowGroupOverlapFractionIsZeroForOrderedGroups() {
        // Non-overlapping, ascending [min,max] ranges (source ordered by the sort key): every group's
        // min is at/above the running max, so nothing overlaps and endpoint boundaries are meaningful.
        List<RowGroupStatistics> ordered = List.of(
                new RowGroupStatistics(bigintTuple(0), bigintTuple(9), 100L, false),
                new RowGroupStatistics(bigintTuple(10), bigintTuple(19), 100L, false),
                new RowGroupStatistics(bigintTuple(20), bigintTuple(29), 100L, false));
        Assertions.assertEquals(0.0, PreSplitFlow.rowGroupOverlapFraction(ordered), 1e-9);
    }

    @Test
    public void rowGroupOverlapFractionIsOneForFullyOverlappingGroups() {
        // Every group spans the whole range (source not ordered by the sort key): each group after the
        // first has its min below the running max, so the overlap fraction is 1 -> caller falls back.
        List<RowGroupStatistics> overlapping = List.of(
                new RowGroupStatistics(bigintTuple(0), bigintTuple(100), 100L, false),
                new RowGroupStatistics(bigintTuple(0), bigintTuple(100), 100L, false),
                new RowGroupStatistics(bigintTuple(0), bigintTuple(100), 100L, false));
        Assertions.assertEquals(1.0, PreSplitFlow.rowGroupOverlapFraction(overlapping), 1e-9);
    }

    @Test
    public void rowGroupOverlapFractionCountsPartialOverlap() {
        // g0=[0,20], g1=[10,30] (min 10 < running max 20 -> overlaps), g2=[40,50] (min 40 >= max 30
        // -> disjoint). 1 of the 2 groups after the first overlaps -> 0.5.
        List<RowGroupStatistics> mixed = List.of(
                new RowGroupStatistics(bigintTuple(0), bigintTuple(20), 100L, false),
                new RowGroupStatistics(bigintTuple(10), bigintTuple(30), 100L, false),
                new RowGroupStatistics(bigintTuple(40), bigintTuple(50), 100L, false));
        Assertions.assertEquals(0.5, PreSplitFlow.rowGroupOverlapFraction(mixed), 1e-9);
    }

    @Test
    public void metaTierMultiPartitionFallsBackWhenRowGroupsOverlap() {
        // Fully-overlapping row groups (unordered source): the overlap gate returns null so the
        // caller uses the data tier instead of collapsing every endpoint onto a couple of values.
        OlapTable table = mockTable(/*partitioned*/ true, /*automatic*/ true);
        PreSplitFlow.Prepared prepared = preparedWithPartitionInSortKey(mock(ScanContext.class));
        List<RowGroupStatistics> overlapping = List.of(
                new RowGroupStatistics(bigintTuple(0), bigintTuple(100), 100L, false),
                new RowGroupStatistics(bigintTuple(0), bigintTuple(100), 100L, false),
                new RowGroupStatistics(bigintTuple(0), bigintTuple(100), 100L, false));
        PreSplitProfile profile = new PreSplitProfile();

        try (MockedConstruction<InsertFromFilesRowGroupStatisticsProvider> ignored =
                Mockito.mockConstruction(InsertFromFilesRowGroupStatisticsProvider.class,
                        (provider, ctx) -> when(provider.fetch(any(SampleRequest.class))).thenReturn(overlapping))) {
            try (PreSplitProfile.Scope attempt =
                         PreSplitProfile.startAttempt(profile, LoadKind.INSERT_FROM_FILES)) {
                Assertions.assertNull(
                        PreSplitFlow.runMetaTierMultiPartitionSampler(table, prepared, LoadKind.INSERT_FROM_FILES),
                        "overlapping row groups must fall back to the data tier");
            }
        }
        Assertions.assertEquals(DefaultPreSplitPipeline.TIER_LABEL_META_TIER,
                profile.toRuntimeProfile().getInfoString("SourceTiers"),
                "a footer attempt must remain visible when it triggers fallback");
    }

    @Test
    public void metaTierMultiPartitionEmitsEndpointsWhenOrdered() {
        // Ordered, non-overlapping row groups (source sorted by the sort key): the meta tier emits
        // paired min/max endpoints per row group as both the sort-key tuples and the parallel
        // partition-source tuples, with no data scan.
        OlapTable table = mockTable(/*partitioned*/ true, /*automatic*/ true);
        PreSplitFlow.Prepared prepared = preparedWithPartitionInSortKey(mock(ScanContext.class));
        List<RowGroupStatistics> ordered = List.of(
                new RowGroupStatistics(bigintTuple(0), bigintTuple(9), 100L, false),
                new RowGroupStatistics(bigintTuple(10), bigintTuple(19), 100L, false));

        try (MockedConstruction<InsertFromFilesRowGroupStatisticsProvider> ignored =
                Mockito.mockConstruction(InsertFromFilesRowGroupStatisticsProvider.class,
                        (provider, ctx) -> when(provider.fetch(any(SampleRequest.class))).thenReturn(ordered))) {
            SampleSet result = PreSplitFlow.runMetaTierMultiPartitionSampler(
                    table, prepared, LoadKind.INSERT_FROM_FILES);

            Assertions.assertNotNull(result, "ordered row groups must stay on the meta tier");
            Assertions.assertFalse(result.getTuples().isEmpty(), "ordered row groups must emit endpoints");
            Assertions.assertEquals(0, result.getTuples().size() % 2, "endpoints are emitted as min/max pairs");
            Assertions.assertEquals(result.getTuples().size(), result.getPartitionSourceTuples().size(),
                    "sort-key and partition-source tuples must stay parallel");
        }
    }

    @Test
    public void metaTierMultiPartitionWeightsEndpointsByRowCount() {
        // A dense row group must contribute more endpoint copies than a sparse one so the boundary
        // planner's row-quantiles reflect row density, not row-group count.
        OlapTable table = mockTable(/*partitioned*/ true, /*automatic*/ true);
        PreSplitFlow.Prepared prepared = preparedWithPartitionInSortKey(mock(ScanContext.class));
        List<RowGroupStatistics> unevenSizes = List.of(
                new RowGroupStatistics(bigintTuple(0), bigintTuple(9), 1_000_000L, false),    // dense
                new RowGroupStatistics(bigintTuple(10), bigintTuple(19), 100L, false));        // sparse

        try (MockedConstruction<InsertFromFilesRowGroupStatisticsProvider> ignored =
                Mockito.mockConstruction(InsertFromFilesRowGroupStatisticsProvider.class,
                        (provider, ctx) -> when(provider.fetch(any(SampleRequest.class))).thenReturn(unevenSizes))) {
            SampleSet result = PreSplitFlow.runMetaTierMultiPartitionSampler(
                    table, prepared, LoadKind.INSERT_FROM_FILES);

            Assertions.assertNotNull(result);
            long denseMinCopies = result.getTuples().stream()
                    .filter(t -> "0".equals(t.getValues().get(0).getStringValue())).count();
            long sparseMinCopies = result.getTuples().stream()
                    .filter(t -> "10".equals(t.getValues().get(0).getStringValue())).count();
            Assertions.assertTrue(denseMinCopies > sparseMinCopies,
                    "dense row group copies (" + denseMinCopies + ") must exceed sparse (" + sparseMinCopies + ")");
        }
    }

    @Test
    public void metaTierMultiPartitionFallsBackWhenPositiveRowGroupLacksStats() {
        // A row group that has rows but no usable min/max (here: truncated stats) would leave those
        // rows unrepresented in the boundaries -> fall back to the data tier rather than planning from
        // the remaining groups.
        OlapTable table = mockTable(/*partitioned*/ true, /*automatic*/ true);
        PreSplitFlow.Prepared prepared = preparedWithPartitionInSortKey(mock(ScanContext.class));
        List<RowGroupStatistics> withBadGroup = List.of(
                new RowGroupStatistics(bigintTuple(0), bigintTuple(9), 100L, false),
                new RowGroupStatistics(bigintTuple(10), bigintTuple(19), 100L, /*truncated*/ true),
                new RowGroupStatistics(bigintTuple(20), bigintTuple(29), 100L, false));

        try (MockedConstruction<InsertFromFilesRowGroupStatisticsProvider> ignored =
                Mockito.mockConstruction(InsertFromFilesRowGroupStatisticsProvider.class,
                        (provider, ctx) -> when(provider.fetch(any(SampleRequest.class))).thenReturn(withBadGroup))) {
            Assertions.assertNull(
                    PreSplitFlow.runMetaTierMultiPartitionSampler(table, prepared, LoadKind.INSERT_FROM_FILES),
                    "a positive-row group without usable stats must fall back to the data tier");
        }
    }

    @Test
    public void metaTierMultiPartitionSkipsNonFileBackedLoadKinds() {
        // The meta-tier multi-partition path serves the two file-backed load kinds only.
        // INSERT-from-table has no footers to read, so it returns null immediately (no provider
        // construction, no footer read) and the caller uses the data tier.
        OlapTable table = mockTable(/*partitioned*/ true, /*automatic*/ true);
        PreSplitFlow.Prepared prepared = preparedWithPartitionInSortKey(mock(ScanContext.class));
        Assertions.assertNull(
                PreSplitFlow.runMetaTierMultiPartitionSampler(table, prepared, LoadKind.INSERT_FROM_TABLE),
                "a load kind without file footers must not use the meta tier");
    }

    @Test
    public void metaTierMultiPartitionServesBrokerLoad() {
        // A Broker Load into a partitioned range-bucket table must plan its cuts from footers just
        // as the equivalent INSERT INTO ... SELECT FROM FILES() does, reading the Broker Load
        // provider (not the FILES one) and emitting the same paired min/max endpoints.
        OlapTable table = mockTable(/*partitioned*/ true, /*automatic*/ true);
        PreSplitFlow.Prepared prepared = preparedWithPartitionInSortKey(mock(ScanContext.class));
        List<RowGroupStatistics> ordered = List.of(
                new RowGroupStatistics(bigintTuple(0), bigintTuple(9), 100L, false),
                new RowGroupStatistics(bigintTuple(10), bigintTuple(19), 100L, false));
        PreSplitProfile profile = new PreSplitProfile();

        try (MockedConstruction<BrokerLoadRowGroupStatisticsProvider> brokerProvider =
                     Mockito.mockConstruction(BrokerLoadRowGroupStatisticsProvider.class,
                             (provider, ctx) -> when(provider.fetch(any(SampleRequest.class))).thenReturn(ordered));
                MockedConstruction<InsertFromFilesRowGroupStatisticsProvider> filesProvider =
                        Mockito.mockConstruction(InsertFromFilesRowGroupStatisticsProvider.class)) {
            SampleSet result;
            try (PreSplitProfile.Scope attempt = PreSplitProfile.startAttempt(profile, LoadKind.BROKER_LOAD)) {
                result = PreSplitFlow.runMetaTierMultiPartitionSampler(table, prepared, LoadKind.BROKER_LOAD);
            }

            Assertions.assertNotNull(result, "an ordered Broker Load source must stay on the meta tier");
            Assertions.assertFalse(result.getTuples().isEmpty(), "ordered row groups must emit endpoints");
            Assertions.assertEquals(result.getTuples().size(), result.getPartitionSourceTuples().size(),
                    "sort-key and partition-source tuples must stay parallel");
            Assertions.assertEquals(1, brokerProvider.constructed().size(),
                    "Broker Load must read footers through its own provider");
            Assertions.assertTrue(filesProvider.constructed().isEmpty(),
                    "the INSERT-from-FILES provider must not be used for a Broker Load");
        }
        Assertions.assertEquals(DefaultPreSplitPipeline.TIER_LABEL_META_TIER,
                profile.toRuntimeProfile().getInfoString("SourceTiers"),
                "a Broker Load served by footers must report the meta tier");
    }

    @Test
    public void metaTierMultiPartitionBrokerLoadFallsBackWhenSourceUnsupported() {
        // The Broker Load provider raises MetaTierUnavailableException for a source FE-local footer
        // reads cannot serve (broker-backed, a mapped key column or a WHERE clause, non-Parquet/ORC format). That
        // must degrade to the data tier, never abort the flow.
        OlapTable table = mockTable(/*partitioned*/ true, /*automatic*/ true);
        PreSplitFlow.Prepared prepared = preparedWithPartitionInSortKey(mock(ScanContext.class));
        PreSplitProfile profile = new PreSplitProfile();

        try (MockedConstruction<BrokerLoadRowGroupStatisticsProvider> ignored =
                Mockito.mockConstruction(BrokerLoadRowGroupStatisticsProvider.class,
                        (provider, ctx) -> when(provider.fetch(any(SampleRequest.class)))
                                .thenThrow(new MetaTierUnavailableException("broker-backed source")))) {
            try (PreSplitProfile.Scope attempt =
                         PreSplitProfile.startAttempt(profile, LoadKind.BROKER_LOAD)) {
                Assertions.assertNull(
                        PreSplitFlow.runMetaTierMultiPartitionSampler(table, prepared, LoadKind.BROKER_LOAD),
                        "a meta-tier-unavailable Broker Load source must fall back to the data tier");
            }
        }
        Assertions.assertEquals("MetaTierUnavailableException: broker-backed source",
                profile.toRuntimeProfile().getInfoString(PreSplitProfile.META_TIER_FALLBACK_REASONS),
                "multi-partition fallback must expose why the footer tier declined");
    }

    // ---------- helpers ----------

    /**
     * Mock an {@link OlapTable} with the partitioned + automatic-partition shape the
     * dispatch gate inspects. The sort key / partition columns the flow uses come from
     * the {@link PreSplitFlow.Prepared} bundle, not the table, so they are not stubbed here.
     */
    private static OlapTable mockTable(boolean partitioned, boolean automatic) {
        OlapTable table = mock(OlapTable.class);
        when(table.getName()).thenReturn("presplit_flow_t");
        PartitionInfo partitionInfo = mock(PartitionInfo.class);
        when(partitionInfo.isPartitioned()).thenReturn(partitioned);
        when(table.getPartitionInfo()).thenReturn(partitionInfo);
        when(table.supportedAutomaticPartition()).thenReturn(automatic);
        return table;
    }

    private static PreSplitFlow.Prepared preparedFor(ScanContext scanContext) {
        List<Column> sortKey = List.of(bigintColumn("sort_col"));
        return new PreSplitFlow.Prepared(scanContext, sortKey, List.of(),
                /*estimatedBytes*/ 0L, mock(ComputeResource.class), List.of());
    }

    private static PreSplitFlow.Prepared preparedWithBytes(long estimatedBytes) {
        List<Column> sortKey = List.of(bigintColumn("sort_col"));
        return new PreSplitFlow.Prepared(mock(ScanContext.class), sortKey, List.of(),
                estimatedBytes, mock(ComputeResource.class), List.of());
    }

    /**
     * Open the coordinator's statics with the real floor helper: only the {@code submit*} methods are
     * stubbed (to {@code submitOutcome}), so the floor is evaluated for real and a plain mock cannot turn it off.
     */
    private static MockedStatic<TabletPreSplitCoordinator> coordinatorWithRealFloor(PreSplitOutcome submitOutcome) {
        return Mockito.mockStatic(TabletPreSplitCoordinator.class,
                invocation -> invocation.getMethod().getName().startsWith("submit")
                        ? submitOutcome
                        : invocation.callRealMethod());
    }

    /**
     * A {@link PreSplitFlow.Prepared} whose partition source column is also the sort key — the shape
     * the meta-tier multi-partition sampler requires (it lifts each partition value out of the
     * row-group min/max sort-key tuple by position).
     */
    private static PreSplitFlow.Prepared preparedWithPartitionInSortKey(ScanContext scanContext) {
        Column sortCol = bigintColumn("sort_col");
        return new PreSplitFlow.Prepared(scanContext, List.of(sortCol), List.of(sortCol),
                /*estimatedBytes*/ 4096L, mock(ComputeResource.class), List.of());
    }

    /** Stub PreSplitTargets.findEligibleTarget to resolve a single-partition target for {@code table}. */
    private static void stubEligibleTarget(
            MockedStatic<PreSplitTargets> targets, Database database, OlapTable table) {
        targets.when(() -> PreSplitTargets.findEligibleTarget(database, table))
                .thenReturn(new PreSplitTargets.EligibleTarget(
                        database, table, /*partitionId*/ 11L,
                        List.of(new IndexPreSplitTarget(/*indexMetaId*/ 1L, /*oldTabletId*/ 22L,
                                List.of(bigintColumn("sort_col"))))));
    }

    /**
     * Stub PreSplitTargets.findEligibleTarget to resolve a single-partition target with a
     * rollup (base + one rollup index target) for {@code table} -- simulates a rollup that
     * became visible after the dispatch-time descope gate read the visible-index count.
     */
    private static void stubEligibleTargetWithRollup(
            MockedStatic<PreSplitTargets> targets, Database database, OlapTable table) {
        targets.when(() -> PreSplitTargets.findEligibleTarget(database, table))
                .thenReturn(new PreSplitTargets.EligibleTarget(
                        database, table, /*partitionId*/ 11L,
                        List.of(
                                new IndexPreSplitTarget(/*indexMetaId*/ 1L, /*oldTabletId*/ 22L,
                                        List.of(bigintColumn("sort_col"))),
                                new IndexPreSplitTarget(/*indexMetaId*/ 2L, /*oldTabletId*/ 33L,
                                        List.of(bigintColumn("sort_col"))))));
    }

    /** Stub DefaultPreSplitPipeline.forLoadKind to return a mock pipeline, returning it for verification. */
    private static DefaultPreSplitPipeline stubPipelineFactory(MockedStatic<DefaultPreSplitPipeline> pipelineStatic) {
        DefaultPreSplitPipeline pipeline = mock(DefaultPreSplitPipeline.class);
        pipelineStatic.when(() -> DefaultPreSplitPipeline.forLoadKind(
                        any(), any(), any(), anyLong(), any(), any(), anyBoolean()))
                .thenReturn(pipeline);
        return pipeline;
    }

    /**
     * Identity-stable {@link java.util.function.BooleanSupplier} so a test can assert the
     * exact same supplier reference is threaded into the await helper via {@code eq(...)}.
     */
    private static final class BooleanSupplierMarker implements java.util.function.BooleanSupplier {
        @Override
        public boolean getAsBoolean() {
            return false;
        }
    }
}
