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

import com.codahale.metrics.Histogram;
import com.codahale.metrics.MetricRegistry;
import com.starrocks.alter.reshard.SplitTabletJobFactory;
import com.starrocks.alter.reshard.TabletReshardJob;
import com.starrocks.alter.reshard.TabletReshardJobMgr;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.catalog.TabletRange;
import com.starrocks.catalog.Tuple;
import com.starrocks.catalog.Variant;
import com.starrocks.common.Config;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.load.BrokerFileGroup;
import com.starrocks.metric.LongCounterMetric;
import com.starrocks.metric.Metric.MetricUnit;
import com.starrocks.metric.MetricRepo;
import com.starrocks.sql.ast.BrokerDesc;
import com.starrocks.sql.ast.ImportColumnDesc;
import com.starrocks.type.VarcharType;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static com.starrocks.alter.reshard.presplit.PresplitTestSupport.DUMMY_CONTEXT;
import static com.starrocks.alter.reshard.presplit.PresplitTestSupport.bigintColumn;
import static com.starrocks.alter.reshard.presplit.PresplitTestSupport.bigintTuple;
import static com.starrocks.alter.reshard.presplit.PresplitTestSupport.brokerFileStatus;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class DefaultPreSplitPipelineTest {

    private static final long OLD_TABLET_ID = 9000L;
    private static final long ROLLUP_TABLET_ID = 9100L;
    private static final long BASE_INDEX_META_ID = 1L;
    private static final long ROLLUP_INDEX_META_ID = 2L;
    private static final List<Column> BASE_SORT_KEY = List.of(bigintColumn("ts"));
    private static final List<Column> ROLLUP_SORT_KEY = List.of(bigintColumn("ts2"));
    private static final long FILE_TOTAL_BYTES = 1024L;
    private static final int ACTIVE_COMPUTE_NODES = 3;
    private static final Duration PRE_SUBMIT_TIMEOUT = Duration.ofSeconds(30);
    private static final Duration POST_SUBMIT_TIMEOUT = Duration.ofSeconds(300);
    private static final Duration POLL_INTERVAL = Duration.ofMillis(1);

    private long savedConfigTargetSize;
    private int savedConfigMaxSplitCount;
    private long savedConfigMinSplitSize;
    private Database database;
    private OlapTable table;
    private TabletReshardJobMgr tabletReshardJobManager;
    private SampleRequest sampleRequest;

    @BeforeEach
    public void setUp() {
        savedConfigTargetSize = Config.tablet_reshard_target_size;
        savedConfigMaxSplitCount = Config.tablet_reshard_max_split_count;
        Config.tablet_reshard_target_size = 10L * DebugUtil.GIGABYTE;
        Config.tablet_reshard_max_split_count = 1024;
        // The pre-split floor is 2 x this = 1024 = FILE_TOTAL_BYTES, so the fixture's samples sit at the
        // floor and still plan; 1024 / 512 = 2 also keeps every tablet count the fixture expects.
        savedConfigMinSplitSize = Config.tablet_reshard_min_split_size;
        Config.tablet_reshard_min_split_size = 512L;

        database = mock(Database.class);
        when(database.getId()).thenReturn(500L);
        table = mock(OlapTable.class);
        when(table.getName()).thenReturn("t");
        when(table.getId()).thenReturn(600L);
        tabletReshardJobManager = mock(TabletReshardJobMgr.class);

        sampleRequest = new SampleRequest(DUMMY_CONTEXT, BASE_SORT_KEY, 16L * DebugUtil.MEGABYTE, 0L);
        // Default single-index shape (matches singleBaseTarget()); tests covering a base+rollup
        // target list restub this via stubVisibleIndexMetas.
        stubVisibleIndexMetas(BASE_INDEX_META_ID);
    }

    @AfterEach
    public void tearDown() {
        Config.tablet_reshard_target_size = savedConfigTargetSize;
        Config.tablet_reshard_max_split_count = savedConfigMaxSplitCount;
        Config.tablet_reshard_min_split_size = savedConfigMinSplitSize;
    }

    private DefaultPreSplitPipeline newPipeline(MetaTierSampler metaTierSampler, Sampler dataTierSampler, Clock clock) {
        return newPipeline(singleBaseTarget(), metaTierSampler, dataTierSampler, clock);
    }

    private DefaultPreSplitPipeline newPipeline(List<IndexPreSplitTarget> indexTargets,
            MetaTierSampler metaTierSampler, Sampler dataTierSampler, Clock clock) {
        return new DefaultPreSplitPipeline(
                metaTierSampler, dataTierSampler, tabletReshardJobManager,
                database, table, indexTargets, FILE_TOTAL_BYTES,
                POLL_INTERVAL, clock, null);
    }

    private static List<IndexPreSplitTarget> singleBaseTarget() {
        return List.of(new IndexPreSplitTarget(BASE_INDEX_META_ID, OLD_TABLET_ID, BASE_SORT_KEY));
    }

    private static List<IndexPreSplitTarget> baseAndRollupTargets() {
        return List.of(
                new IndexPreSplitTarget(BASE_INDEX_META_ID, OLD_TABLET_ID, BASE_SORT_KEY),
                new IndexPreSplitTarget(ROLLUP_INDEX_META_ID, ROLLUP_TABLET_ID, ROLLUP_SORT_KEY));
    }

    /** Stubs {@code table.getVisibleIndexMetas()} to the given index-meta ids, base first. */
    private void stubVisibleIndexMetas(long... indexMetaIds) {
        List<MaterializedIndexMeta> metas = new ArrayList<>();
        for (long indexMetaId : indexMetaIds) {
            MaterializedIndexMeta meta = mock(MaterializedIndexMeta.class);
            when(meta.getIndexMetaId()).thenReturn(indexMetaId);
            metas.add(meta);
        }
        when(table.getVisibleIndexMetas()).thenReturn(metas);
    }

    @Test
    public void testMetaTierReturnsBoundariesProducesPreparedJobAndSkipsDataTier() throws Exception {
        BoundaryPlannerResult metaTierResult = new BoundaryPlannerResult(List.of(bigintTuple(50)));
        AtomicReference<SampleRequest> dataTierCallCapture = new AtomicReference<>();
        MetaTierSampler metaTier = (request, requestedTabletCount) -> metaTierResult;
        Sampler dataTier = request -> {
            dataTierCallCapture.set(request);
            throw new StarRocksException("dataTier should not be called");
        };
        PreSplitProfile profile = new PreSplitProfile();

        TabletReshardJob fakeJob = mock(TabletReshardJob.class);
        try (MockedStatic<SplitTabletJobFactory> mocked = Mockito.mockStatic(SplitTabletJobFactory.class)) {
            mocked.when(() -> SplitTabletJobFactory.forExternalBoundaries(eq(database), eq(table), any()))
                    .thenReturn(fakeJob);

            DefaultPreSplitPipeline pipeline = newPipeline(metaTier, dataTier, Clock.systemUTC());
            Optional<PreSplitPipeline.PreparedReshardJob> prepared;
            try (PreSplitProfile.Scope ignored =
                         PreSplitProfile.startAttempt(profile, LoadKind.INSERT_FROM_FILES)) {
                prepared = pipeline.preSubmit(sampleRequest, ACTIVE_COMPUTE_NODES, PRE_SUBMIT_TIMEOUT);
            }

            Assertions.assertTrue(prepared.isPresent());
            Assertions.assertSame(fakeJob, prepared.get().payload());
            Assertions.assertNull(dataTierCallCapture.get(), "data tier must not be invoked when meta tier succeeds");
            Assertions.assertEquals(FILE_TOTAL_BYTES,
                    profile.toRuntimeProfile().getCounter(PreSplitProfile.ESTIMATED_INPUT_BYTES).getValue(),
                    "metadata-only attempts must expose the estimate that sized the split");
        }
    }

    @Test
    public void testPreSubmitSizesAgainstTableTargetSize() throws Exception {
        long tableTargetSize = 128L;
        when(table.getTabletReshardTargetSizeOverride(anyLong()))
                .thenAnswer(invocation -> (long) invocation.getArgument(0) > 0 ? tableTargetSize : 0L);
        AtomicReference<Integer> requestedTabletCount = new AtomicReference<>();
        MetaTierSampler metaTier = (request, requested) -> {
            requestedTabletCount.set(requested);
            return new BoundaryPlannerResult(List.of(bigintTuple(50)));
        };
        Sampler dataTier = request -> {
            throw new StarRocksException("dataTier should not be called");
        };

        TabletReshardJob fakeJob = mock(TabletReshardJob.class);
        try (MockedStatic<SplitTabletJobFactory> mocked = Mockito.mockStatic(SplitTabletJobFactory.class)) {
            mocked.when(() -> SplitTabletJobFactory.forExternalBoundaries(any(), any(), any())).thenReturn(fakeJob);
            newPipeline(metaTier, dataTier, Clock.systemUTC())
                    .preSubmit(sampleRequest, ACTIVE_COMPUTE_NODES, PRE_SUBMIT_TIMEOUT);
        }

        // 1024 bytes against a 128-byte target is 8 tablets, rounded up to a multiple of the 3 nodes. Against the
        // cluster target the same bytes would ask for the 2-tablet floor.
        Assertions.assertEquals(9, requestedTabletCount.get());
    }

    @Test
    public void testMetaTierUnavailableFallsBackToDataTier() throws Exception {
        MetaTierSampler metaTier = (request, requestedTabletCount) -> {
            throw new MetaTierUnavailableException("test: row-group statistics overlap");
        };
        Sampler dataTier = request -> new SampleSet(
                List.of(bigintTuple(10), bigintTuple(20), bigintTuple(30), bigintTuple(40)),
                new Estimates(FILE_TOTAL_BYTES, 4L));
        PreSplitProfile profile = new PreSplitProfile();

        TabletReshardJob fakeJob = mock(TabletReshardJob.class);
        try (MockedStatic<SplitTabletJobFactory> mocked = Mockito.mockStatic(SplitTabletJobFactory.class)) {
            mocked.when(() -> SplitTabletJobFactory.forExternalBoundaries(any(), any(), any()))
                    .thenReturn(fakeJob);

            DefaultPreSplitPipeline pipeline = newPipeline(metaTier, dataTier, Clock.systemUTC());
            Optional<PreSplitPipeline.PreparedReshardJob> prepared;
            try (PreSplitProfile.Scope ignored =
                         PreSplitProfile.startAttempt(profile, LoadKind.INSERT_FROM_FILES)) {
                prepared = pipeline.preSubmit(sampleRequest, ACTIVE_COMPUTE_NODES, PRE_SUBMIT_TIMEOUT);
            }

            Assertions.assertTrue(prepared.isPresent());
            Assertions.assertEquals("meta_tier, data_tier",
                    profile.toRuntimeProfile().getInfoString("SourceTiers"),
                    "fallback profiles must retain both attempted tiers");
            Assertions.assertEquals("MetaTierUnavailableException: test: row-group statistics overlap",
                    profile.toRuntimeProfile().getInfoString(PreSplitProfile.META_TIER_FALLBACK_REASONS),
                    "fallback profiles must expose why the footer tier declined");
        }
    }

    @Test
    public void testMetaTierFooterIoFailureFallsBackToDataTierAndRecordsReason() throws Exception {
        IOException footerIoFailure = new IOException(
                "ApiCallTimeoutException: Client execution did not complete within 60000 millis");
        MetaTierSampler metaTier = (request, requestedTabletCount) -> {
            throw new MetaTierUnavailableException(
                    "failed to read ORC footer for s3://bucket/source.orc: " + footerIoFailure.getMessage(),
                    footerIoFailure);
        };
        AtomicReference<SampleRequest> dataTierCallCapture = new AtomicReference<>();
        Sampler dataTier = request -> {
            dataTierCallCapture.set(request);
            return new SampleSet(
                    List.of(bigintTuple(10), bigintTuple(20), bigintTuple(30), bigintTuple(40)),
                    new Estimates(FILE_TOTAL_BYTES, 4L));
        };
        PreSplitProfile profile = new PreSplitProfile();

        TabletReshardJob fakeJob = mock(TabletReshardJob.class);
        try (MockedStatic<SplitTabletJobFactory> mocked = Mockito.mockStatic(SplitTabletJobFactory.class)) {
            mocked.when(() -> SplitTabletJobFactory.forExternalBoundaries(any(), any(), any()))
                    .thenReturn(fakeJob);

            DefaultPreSplitPipeline pipeline = newPipeline(metaTier, dataTier, Clock.systemUTC());
            Optional<PreSplitPipeline.PreparedReshardJob> prepared;
            try (PreSplitProfile.Scope ignored =
                         PreSplitProfile.startAttempt(profile, LoadKind.INSERT_FROM_FILES)) {
                prepared = pipeline.preSubmit(sampleRequest, ACTIVE_COMPUTE_NODES, PRE_SUBMIT_TIMEOUT);
            }

            Assertions.assertTrue(prepared.isPresent(),
                    "a footer I/O failure must use data-tier boundaries instead of skipping pre-split");
            SampleRequest fallbackRequest = dataTierCallCapture.get();
            Assertions.assertNotNull(fallbackRequest, "the fallback must invoke the data tier");
            Assertions.assertSame(sampleRequest.getScanContext(), fallbackRequest.getScanContext());
            Assertions.assertEquals(sampleRequest.getSortKey(), fallbackRequest.getSortKey());
            Assertions.assertEquals(
                    sampleRequest.getPartitionSourceColumns(), fallbackRequest.getPartitionSourceColumns());
            Assertions.assertEquals(sampleRequest.getSampleByteLimit(), fallbackRequest.getSampleByteLimit());
            Assertions.assertEquals(sampleRequest.getSeed(), fallbackRequest.getSeed());
            Assertions.assertTrue(fallbackRequest.getQueryTimeoutSeconds() > 0,
                    "the fallback request must carry the remaining pre-submit budget");
            Assertions.assertEquals("meta_tier, data_tier",
                    profile.toRuntimeProfile().getInfoString("SourceTiers"));
            Assertions.assertEquals(
                    "MetaTierUnavailableException: failed to read ORC footer for "
                            + "s3://bucket/source.orc: " + footerIoFailure.getMessage(),
                    profile.toRuntimeProfile().getInfoString(PreSplitProfile.META_TIER_FALLBACK_REASONS));
        }
    }

    @Test
    public void testDataTierSampleBoundedByRemainingBudget() throws Exception {
        // "Make the soft deadline hard": the data tier must hand its sampler a
        // SampleRequest whose query_timeout equals the remaining pre-submit
        // budget, so an over-budget BE sample is cancelled rather than running
        // the deadline over by a full sample phase. A fixed clock makes the
        // remaining budget exactly PRE_SUBMIT_TIMEOUT.
        MetaTierSampler metaTier = (request, requestedTabletCount) -> {
            throw new MetaTierUnavailableException("test: force data-tier fallback");
        };
        AtomicReference<SampleRequest> dataTierCallCapture = new AtomicReference<>();
        Sampler dataTier = request -> {
            dataTierCallCapture.set(request);
            return new SampleSet(
                    List.of(bigintTuple(10), bigintTuple(20), bigintTuple(30), bigintTuple(40)),
                    new Estimates(FILE_TOTAL_BYTES, 4L));
        };
        Clock fixedClock = Clock.fixed(Instant.ofEpochSecond(1_000_000L), ZoneId.of("UTC"));

        TabletReshardJob fakeJob = mock(TabletReshardJob.class);
        try (MockedStatic<SplitTabletJobFactory> mocked = Mockito.mockStatic(SplitTabletJobFactory.class)) {
            mocked.when(() -> SplitTabletJobFactory.forExternalBoundaries(any(), any(), any()))
                    .thenReturn(fakeJob);

            DefaultPreSplitPipeline pipeline = newPipeline(metaTier, dataTier, fixedClock);
            pipeline.preSubmit(sampleRequest, ACTIVE_COMPUTE_NODES, PRE_SUBMIT_TIMEOUT);

            SampleRequest captured = dataTierCallCapture.get();
            Assertions.assertNotNull(captured, "data tier must be invoked on meta-tier fallback");
            Assertions.assertEquals((int) PRE_SUBMIT_TIMEOUT.toSeconds(), captured.getQueryTimeoutSeconds(),
                    "data-tier sample must be capped at the remaining pre-submit budget");
            // withQueryTimeoutSeconds is a pure copy — every other field carries through.
            Assertions.assertEquals(sampleRequest.getSampleByteLimit(), captured.getSampleByteLimit());
            Assertions.assertEquals(sampleRequest.getSeed(), captured.getSeed());
            Assertions.assertEquals(sampleRequest.getSortKey(), captured.getSortKey());
            // The original request the coordinator built is left uncapped (0).
            Assertions.assertEquals(0, sampleRequest.getQueryTimeoutSeconds());
        }
    }

    @Test
    public void testMetaTierNoSplitShortCircuitsBeforeFactory() throws Exception {
        MetaTierSampler metaTier = (request, requestedTabletCount) -> BoundaryPlannerResult.NO_SPLIT;
        Sampler dataTier = request -> {
            throw new AssertionError("data tier must not be invoked when meta tier returns NO_SPLIT");
        };
        PreSplitProfile profile = new PreSplitProfile();

        try (MockedStatic<SplitTabletJobFactory> mocked = Mockito.mockStatic(SplitTabletJobFactory.class)) {
            DefaultPreSplitPipeline pipeline = newPipeline(metaTier, dataTier, Clock.systemUTC());
            Optional<PreSplitPipeline.PreparedReshardJob> prepared;
            try (PreSplitProfile.Scope ignored =
                         PreSplitProfile.startAttempt(profile, LoadKind.INSERT_FROM_FILES)) {
                prepared = pipeline.preSubmit(sampleRequest, ACTIVE_COMPUTE_NODES, PRE_SUBMIT_TIMEOUT);
            }

            Assertions.assertTrue(prepared.isEmpty(), "NO_SPLIT must short-circuit to Optional.empty");
            Assertions.assertEquals(DefaultPreSplitPipeline.TIER_LABEL_META_TIER,
                    profile.toRuntimeProfile().getInfoString("SourceTiers"),
                    "NO_SPLIT attempts must still identify the source tier that produced the result");
            mocked.verifyNoInteractions();
        }
    }

    @Test
    public void testDataTierNoSplitShortCircuitsBeforeFactory() throws Exception {
        MetaTierSampler metaTier = (request, requestedTabletCount) -> {
            throw new MetaTierUnavailableException("test: composite sort key");
        };
        // Empty sample set produces NO_SPLIT in BoundaryPlanner.planRowQuantileBoundaries.
        Sampler dataTier = request -> SampleSet.EMPTY;

        try (MockedStatic<SplitTabletJobFactory> mocked = Mockito.mockStatic(SplitTabletJobFactory.class)) {
            DefaultPreSplitPipeline pipeline = newPipeline(metaTier, dataTier, Clock.systemUTC());
            Optional<PreSplitPipeline.PreparedReshardJob> prepared =
                    pipeline.preSubmit(sampleRequest, ACTIVE_COMPUTE_NODES, PRE_SUBMIT_TIMEOUT);

            Assertions.assertTrue(prepared.isEmpty());
            mocked.verifyNoInteractions();
        }
    }

    @Test
    public void testDataTierFailurePropagatesAsSampleFailed() {
        MetaTierSampler metaTier = (request, requestedTabletCount) -> {
            throw new MetaTierUnavailableException("test: stats missing");
        };
        Sampler dataTier = request -> {
            throw new StarRocksException("simulated executor RPC failure");
        };

        DefaultPreSplitPipeline pipeline = newPipeline(metaTier, dataTier, Clock.systemUTC());
        StarRocksException thrown = Assertions.assertThrows(StarRocksException.class,
                () -> pipeline.preSubmit(sampleRequest, ACTIVE_COMPUTE_NODES, PRE_SUBMIT_TIMEOUT));
        Assertions.assertTrue(thrown.getMessage().contains("simulated executor RPC failure"));
    }

    @Test
    public void testPreSubmitDeadlineElapsedBetweenTiersTriggersTimeout() {
        AdvanceableClock clock = new AdvanceableClock(Instant.parse("2026-01-01T00:00:00Z"));
        MetaTierSampler metaTier = (request, requestedTabletCount) -> {
            clock.advance(Duration.ofSeconds(31));
            throw new MetaTierUnavailableException("test: stale stats");
        };
        Sampler dataTier = request -> {
            throw new AssertionError("data tier must not run after the deadline elapsed");
        };

        DefaultPreSplitPipeline pipeline = newPipeline(metaTier, dataTier, clock);
        Assertions.assertThrows(PreSplitPreSubmitTimeoutException.class,
                () -> pipeline.preSubmit(sampleRequest, ACTIVE_COMPUTE_NODES, Duration.ofSeconds(30)));
    }

    @Test
    public void testSubmitDelegatesToReshardJobMgr() throws Exception {
        TabletReshardJob fakeJob = mock(TabletReshardJob.class);
        PreSplitPipeline.PreparedReshardJob prepared = new PreSplitPipeline.PreparedReshardJob(fakeJob);

        DefaultPreSplitPipeline pipeline = newPipeline(
                (r, k) -> BoundaryPlannerResult.NO_SPLIT, r -> SampleSet.EMPTY, Clock.systemUTC());
        pipeline.submit(prepared);

        verify(tabletReshardJobManager).addTabletReshardJob(fakeJob);
    }

    @Test
    public void testAwaitFinishedReturnsOnTerminalFinished() throws Exception {
        TabletReshardJob fakeJob = mock(TabletReshardJob.class);
        when(fakeJob.getJobId()).thenReturn(42L);
        when(fakeJob.getJobState()).thenReturn(TabletReshardJob.JobState.FINISHED);
        when(tabletReshardJobManager.getTabletReshardJob(42L)).thenReturn(fakeJob);

        DefaultPreSplitPipeline pipeline = newPipeline(
                (r, k) -> BoundaryPlannerResult.NO_SPLIT, r -> SampleSet.EMPTY, Clock.systemUTC());
        pipeline.awaitFinished(new PreSplitPipeline.PreparedReshardJob(fakeJob), POST_SUBMIT_TIMEOUT, () -> false);
    }

    @Test
    public void testAwaitFinishedThrowsOnTerminalAborted() {
        TabletReshardJob fakeJob = mock(TabletReshardJob.class);
        when(fakeJob.getJobId()).thenReturn(99L);
        when(fakeJob.getJobState()).thenReturn(TabletReshardJob.JobState.ABORTED);
        when(fakeJob.getErrorMessage()).thenReturn("simulated shard creation error");
        when(tabletReshardJobManager.getTabletReshardJob(99L)).thenReturn(fakeJob);

        DefaultPreSplitPipeline pipeline = newPipeline(
                (r, k) -> BoundaryPlannerResult.NO_SPLIT, r -> SampleSet.EMPTY, Clock.systemUTC());
        StarRocksException thrown = Assertions.assertThrows(StarRocksException.class,
                () -> pipeline.awaitFinished(new PreSplitPipeline.PreparedReshardJob(fakeJob), POST_SUBMIT_TIMEOUT, () -> false));
        Assertions.assertTrue(thrown.getMessage().contains("99"));
        Assertions.assertTrue(thrown.getMessage().contains("simulated shard creation error"));
    }

    @Test
    public void testAwaitFinishedThrowsPostSubmitTimeoutWhenDeadlineElapses() {
        AdvanceableClock clock = new AdvanceableClock(Instant.parse("2026-01-01T00:00:00Z"));
        TabletReshardJob fakeJob = mock(TabletReshardJob.class);
        when(fakeJob.getJobId()).thenReturn(7L);
        // Pin in a non-terminal state forever; the clock advances every poll iteration.
        when(fakeJob.getJobState()).thenAnswer(invocation -> {
            clock.advance(Duration.ofSeconds(60));
            return TabletReshardJob.JobState.RUNNING;
        });
        when(tabletReshardJobManager.getTabletReshardJob(7L)).thenReturn(fakeJob);

        DefaultPreSplitPipeline pipeline = newPipeline(
                (r, k) -> BoundaryPlannerResult.NO_SPLIT, r -> SampleSet.EMPTY, clock);
        Assertions.assertThrows(PreSplitPostSubmitTimeoutException.class,
                () -> pipeline.awaitFinished(new PreSplitPipeline.PreparedReshardJob(fakeJob),
                        Duration.ofSeconds(120), () -> false));
    }

    @Test
    public void testAwaitFinishedAbortsWhenShouldAbortReturnsTrue() {
        // Cancel-aware path: a supplier that returns true short-circuits the
        // helper before it polls the reshard manager. The helper throws
        // StarRocksException with an "await abandoned" message so the caller
        // routes through the fail-safe wrapper.
        TabletReshardJob fakeJob = mock(TabletReshardJob.class);
        when(fakeJob.getJobId()).thenReturn(55L);

        DefaultPreSplitPipeline pipeline = newPipeline(
                (r, k) -> BoundaryPlannerResult.NO_SPLIT, r -> SampleSet.EMPTY, Clock.systemUTC());
        StarRocksException thrown = Assertions.assertThrows(StarRocksException.class,
                () -> pipeline.awaitFinished(new PreSplitPipeline.PreparedReshardJob(fakeJob),
                        POST_SUBMIT_TIMEOUT, () -> true));
        Assertions.assertTrue(thrown.getMessage().contains("await abandoned"),
                "shouldAbort short-circuit must signal the cancellation reason");
        // shouldAbort fires before any reshard-manager poll.
        Mockito.verifyNoInteractions(tabletReshardJobManager);
    }

    @Test
    public void testAwaitFinishedThrowsWhenJobDisappears() {
        TabletReshardJob fakeJob = mock(TabletReshardJob.class);
        when(fakeJob.getJobId()).thenReturn(11L);
        when(tabletReshardJobManager.getTabletReshardJob(11L)).thenReturn(null);

        DefaultPreSplitPipeline pipeline = newPipeline(
                (r, k) -> BoundaryPlannerResult.NO_SPLIT, r -> SampleSet.EMPTY, Clock.systemUTC());
        StarRocksException thrown = Assertions.assertThrows(StarRocksException.class,
                () -> pipeline.awaitFinished(new PreSplitPipeline.PreparedReshardJob(fakeJob), POST_SUBMIT_TIMEOUT, () -> false));
        Assertions.assertTrue(thrown.getMessage().contains("disappeared"));
    }

    @Test
    public void testBuildTabletRangesProducesCountPlusOneRanges() {
        List<TabletRange> ranges = DefaultPreSplitPipeline.buildTabletRanges(
                List.of(bigintTuple(10), bigintTuple(20), bigintTuple(30)));
        Assertions.assertEquals(4, ranges.size());

        TabletRange first = ranges.get(0);
        Assertions.assertTrue(first.getRange().isMinimum(), "first range must open to -infinity");
        Assertions.assertFalse(first.getRange().isUpperBoundIncluded(), "upper bound must be exclusive");

        TabletRange middle = ranges.get(1);
        Assertions.assertTrue(middle.getRange().isLowerBoundIncluded(), "interior lower bound must be inclusive");
        Assertions.assertFalse(middle.getRange().isUpperBoundIncluded(), "interior upper bound must be exclusive");
        Assertions.assertEquals(bigintTuple(10), middle.getRange().getLowerBound());
        Assertions.assertEquals(bigintTuple(20), middle.getRange().getUpperBound());

        TabletRange last = ranges.get(3);
        Assertions.assertTrue(last.getRange().isMaximum(), "last range must close at +infinity");
        Assertions.assertTrue(last.getRange().isLowerBoundIncluded(), "lower bound must be inclusive");
    }

    @Test
    public void testBuildTabletRangesWithSingleBoundaryProducesTwoRanges() {
        List<TabletRange> ranges = DefaultPreSplitPipeline.buildTabletRanges(List.of(bigintTuple(100)));
        Assertions.assertEquals(2, ranges.size());
        Assertions.assertTrue(ranges.get(0).getRange().isMinimum());
        Assertions.assertTrue(ranges.get(1).getRange().isMaximum());
    }

    // ---------- preSubmit: unified per-index plan ----------

    @Test
    public void preSubmit_singleIndex_buildsSingleEntryMapJob() throws Exception {
        // A single-index target list (base only) builds one job from a single-entry
        // {oldTabletId -> ranges} map.
        BoundaryPlannerResult metaTierResult = new BoundaryPlannerResult(List.of(bigintTuple(50)));
        MetaTierSampler metaTier = (request, requestedTabletCount) -> metaTierResult;
        Sampler dataTier = request -> {
            throw new StarRocksException("dataTier should not be called");
        };

        TabletReshardJob fakeJob = mock(TabletReshardJob.class);
        try (MockedStatic<SplitTabletJobFactory> mocked = Mockito.mockStatic(SplitTabletJobFactory.class)) {
            @SuppressWarnings("unchecked")
            ArgumentCaptor<Map<Long, List<TabletRange>>> mapCaptor = ArgumentCaptor.forClass(Map.class);
            mocked.when(() -> SplitTabletJobFactory.forExternalBoundaries(
                            eq(database), eq(table), mapCaptor.capture()))
                    .thenReturn(fakeJob);

            DefaultPreSplitPipeline pipeline = newPipeline(metaTier, dataTier, Clock.systemUTC());
            Optional<PreSplitPipeline.PreparedReshardJob> prepared =
                    pipeline.preSubmit(sampleRequest, ACTIVE_COMPUTE_NODES, PRE_SUBMIT_TIMEOUT);

            Assertions.assertTrue(prepared.isPresent());
            Assertions.assertSame(fakeJob, prepared.get().payload());
            Map<Long, List<TabletRange>> map = mapCaptor.getValue();
            Assertions.assertEquals(1, map.size());
            Assertions.assertTrue(map.containsKey(OLD_TABLET_ID));
        }
    }

    @Test
    public void preSubmit_baseAndRollup_splitsBoth() throws Exception {
        // Both the base and a rollup produce cuts -> the {oldTabletId -> ranges} map has two entries.
        stubVisibleIndexMetas(BASE_INDEX_META_ID, ROLLUP_INDEX_META_ID);
        BoundaryPlannerResult metaTierResult = new BoundaryPlannerResult(List.of(bigintTuple(50)));
        MetaTierSampler metaTier = (request, requestedTabletCount) -> metaTierResult;
        Sampler dataTier = request -> {
            throw new StarRocksException("dataTier should not be called");
        };

        TabletReshardJob fakeJob = mock(TabletReshardJob.class);
        try (MockedStatic<SplitTabletJobFactory> mocked = Mockito.mockStatic(SplitTabletJobFactory.class)) {
            @SuppressWarnings("unchecked")
            ArgumentCaptor<Map<Long, List<TabletRange>>> mapCaptor = ArgumentCaptor.forClass(Map.class);
            mocked.when(() -> SplitTabletJobFactory.forExternalBoundaries(
                            eq(database), eq(table), mapCaptor.capture()))
                    .thenReturn(fakeJob);

            DefaultPreSplitPipeline pipeline = newPipeline(baseAndRollupTargets(), metaTier, dataTier, Clock.systemUTC());
            Optional<PreSplitPipeline.PreparedReshardJob> prepared =
                    pipeline.preSubmit(sampleRequest, ACTIVE_COMPUTE_NODES, PRE_SUBMIT_TIMEOUT);

            Assertions.assertTrue(prepared.isPresent());
            Assertions.assertSame(fakeJob, prepared.get().payload());
            Map<Long, List<TabletRange>> map = mapCaptor.getValue();
            Assertions.assertEquals(2, map.size());
            Assertions.assertTrue(map.containsKey(OLD_TABLET_ID));
            Assertions.assertTrue(map.containsKey(ROLLUP_TABLET_ID));
        }
    }

    @Test
    public void aBaseIndexWhoseKeysAreNotReadFromTheFilesStopsTheSinglePartitionPipeline() {
        // COLUMNS (ts2) COLUMNS FROM PATH AS (ts): the base sorts by ts, which the load takes from the path, and the
        // rollup by ts2, which it reads from the files. Footers carry neither path values nor the base key.
        stubVisibleIndexMetas(BASE_INDEX_META_ID, ROLLUP_INDEX_META_ID);
        BrokerFileGroup fileGroup = mock(BrokerFileGroup.class);
        when(fileGroup.getFileFormat()).thenReturn("parquet");
        when(fileGroup.getColumnsFromPath()).thenReturn(List.of("ts"));
        when(fileGroup.getColumnExprList()).thenReturn(List.of(new ImportColumnDesc("ts2"), new ImportColumnDesc("ts")));
        BrokerLoadScanContext scanContext = new BrokerLoadScanContext(new BrokerDesc(Map.of()), List.of(fileGroup),
                List.of(List.of(brokerFileStatus("s3://b/ts=7/x.parquet", FILE_TOTAL_BYTES))), mock(ComputeResource.class),
                "UTC", List.of(), Map.of(), Map.of("ts", "`ts`"), List.of(), SampleSessionSemantics.NONE, null, List.of(),
                List.of("ts"), null, List.of("ts"));
        MetaTierSampler metaTier = (request, requestedTabletCount) -> {
            throw new MetaTierUnavailableException("test: no footer carries a path value");
        };
        AtomicInteger runnerCalls = new AtomicInteger();
        Sampler dataTier = new ReservoirSampler(new BrokerLoadSampleSubqueryExecutor(
                (sql, computeResource, queryTimeoutSeconds) -> {
                    runnerCalls.incrementAndGet();
                    return List.of();
                }));
        DefaultPreSplitPipeline pipeline = newPipeline(baseAndRollupTargets(), metaTier, dataTier, Clock.systemUTC());
        SampleRequest request = new SampleRequest(scanContext, BASE_SORT_KEY, 16L * DebugUtil.MEGABYTE, 0L);

        PreSplitSourceUnsupportedException thrown = Assertions.assertThrows(PreSplitSourceUnsupportedException.class,
                () -> pipeline.preSubmit(request, ACTIVE_COMPUTE_NODES, PRE_SUBMIT_TIMEOUT));
        Assertions.assertEquals(SkipReason.UNSUPPORTED_LOAD_SOURCE, thrown.reason());
        Assertions.assertEquals(0, runnerCalls.get(), "the base request declined; the rollup request was never built");
    }

    @Test
    public void preSubmit_rollupNoCuts_baseOnly() throws Exception {
        // The rollup's own sort key yields NO_SPLIT while the base still produces cuts -- the
        // map ends up with only the base entry (a base-only submit is allowed).
        stubVisibleIndexMetas(BASE_INDEX_META_ID, ROLLUP_INDEX_META_ID);
        BoundaryPlannerResult metaTierResult = new BoundaryPlannerResult(List.of(bigintTuple(50)));
        MetaTierSampler metaTier = (request, requestedTabletCount) ->
                request.getSortKey().equals(BASE_SORT_KEY) ? metaTierResult : BoundaryPlannerResult.NO_SPLIT;
        Sampler dataTier = request -> {
            throw new StarRocksException("dataTier should not be called");
        };

        TabletReshardJob fakeJob = mock(TabletReshardJob.class);
        try (MockedStatic<SplitTabletJobFactory> mocked = Mockito.mockStatic(SplitTabletJobFactory.class)) {
            @SuppressWarnings("unchecked")
            ArgumentCaptor<Map<Long, List<TabletRange>>> mapCaptor = ArgumentCaptor.forClass(Map.class);
            mocked.when(() -> SplitTabletJobFactory.forExternalBoundaries(
                            eq(database), eq(table), mapCaptor.capture()))
                    .thenReturn(fakeJob);

            DefaultPreSplitPipeline pipeline = newPipeline(baseAndRollupTargets(), metaTier, dataTier, Clock.systemUTC());
            Optional<PreSplitPipeline.PreparedReshardJob> prepared =
                    pipeline.preSubmit(sampleRequest, ACTIVE_COMPUTE_NODES, PRE_SUBMIT_TIMEOUT);

            Assertions.assertTrue(prepared.isPresent(), "base-only cuts must still submit (allowed base-only)");
            Assertions.assertSame(fakeJob, prepared.get().payload());
            Map<Long, List<TabletRange>> map = mapCaptor.getValue();
            Assertions.assertEquals(1, map.size());
            Assertions.assertTrue(map.containsKey(OLD_TABLET_ID));
        }
    }

    @Test
    public void preSubmit_baseMetaTierRollupDataTier_bothPlanned() throws Exception {
        // Per-index tier independence: the base's sort key reaches meta tier, the rollup's own
        // sort key is meta-tier-unavailable and falls back to data tier -- both still contribute
        // cuts to the combined map.
        stubVisibleIndexMetas(BASE_INDEX_META_ID, ROLLUP_INDEX_META_ID);
        BoundaryPlannerResult metaTierResult = new BoundaryPlannerResult(List.of(bigintTuple(50)));
        MetaTierSampler metaTier = (request, requestedTabletCount) -> {
            if (request.getSortKey().equals(BASE_SORT_KEY)) {
                return metaTierResult;
            }
            throw new MetaTierUnavailableException("test: rollup meta tier unavailable");
        };
        Sampler dataTier = request -> new SampleSet(
                List.of(bigintTuple(10), bigintTuple(20), bigintTuple(30), bigintTuple(40)),
                new Estimates(FILE_TOTAL_BYTES, 4L));

        TabletReshardJob fakeJob = mock(TabletReshardJob.class);
        try (MockedStatic<SplitTabletJobFactory> mocked = Mockito.mockStatic(SplitTabletJobFactory.class)) {
            @SuppressWarnings("unchecked")
            ArgumentCaptor<Map<Long, List<TabletRange>>> mapCaptor = ArgumentCaptor.forClass(Map.class);
            mocked.when(() -> SplitTabletJobFactory.forExternalBoundaries(
                            eq(database), eq(table), mapCaptor.capture()))
                    .thenReturn(fakeJob);

            DefaultPreSplitPipeline pipeline = newPipeline(baseAndRollupTargets(), metaTier, dataTier, Clock.systemUTC());
            Optional<PreSplitPipeline.PreparedReshardJob> prepared =
                    pipeline.preSubmit(sampleRequest, ACTIVE_COMPUTE_NODES, PRE_SUBMIT_TIMEOUT);

            Assertions.assertTrue(prepared.isPresent());
            Map<Long, List<TabletRange>> map = mapCaptor.getValue();
            Assertions.assertEquals(2, map.size(),
                    "per-index tier independence: both base (meta) and rollup (data) must contribute cuts");
            Assertions.assertTrue(map.containsKey(OLD_TABLET_ID));
            Assertions.assertTrue(map.containsKey(ROLLUP_TABLET_ID));
        }
    }

    @Test
    public void preSubmit_visibleIndexAppearedAfterSnapshot_skips() throws Exception {
        // The eligibility snapshot only captured the base index, but a rollup has since become
        // visible on the live table -- the final id-set re-check must detect the mismatch and
        // skip entirely (never a base-only partial submit).
        stubVisibleIndexMetas(BASE_INDEX_META_ID, ROLLUP_INDEX_META_ID);
        BoundaryPlannerResult metaTierResult = new BoundaryPlannerResult(List.of(bigintTuple(50)));
        MetaTierSampler metaTier = (request, requestedTabletCount) -> metaTierResult;
        Sampler dataTier = request -> {
            throw new StarRocksException("dataTier should not be called");
        };

        try (MockedStatic<SplitTabletJobFactory> mocked = Mockito.mockStatic(SplitTabletJobFactory.class)) {
            DefaultPreSplitPipeline pipeline = newPipeline(metaTier, dataTier, Clock.systemUTC());
            Optional<PreSplitPipeline.PreparedReshardJob> prepared =
                    pipeline.preSubmit(sampleRequest, ACTIVE_COMPUTE_NODES, PRE_SUBMIT_TIMEOUT);

            Assertions.assertTrue(prepared.isEmpty(), "a visible-index-set mismatch must skip, never a base-only submit");
            mocked.verifyNoInteractions();
        }
    }

    @Test
    public void preSubmit_noIndexCuts_returnsEmpty() throws Exception {
        MetaTierSampler metaTier = (request, requestedTabletCount) -> BoundaryPlannerResult.NO_SPLIT;
        Sampler dataTier = request -> {
            throw new AssertionError("data tier must not be invoked when meta tier returns NO_SPLIT");
        };

        try (MockedStatic<SplitTabletJobFactory> mocked = Mockito.mockStatic(SplitTabletJobFactory.class)) {
            DefaultPreSplitPipeline pipeline = newPipeline(baseAndRollupTargets(), metaTier, dataTier, Clock.systemUTC());
            Optional<PreSplitPipeline.PreparedReshardJob> prepared =
                    pipeline.preSubmit(sampleRequest, ACTIVE_COMPUTE_NODES, PRE_SUBMIT_TIMEOUT);

            Assertions.assertTrue(prepared.isEmpty());
            mocked.verifyNoInteractions();
        }
    }

    @Test
    public void preSubmit_recordsTierForFirstContributingIndexOnly() throws Exception {
        // Base yields 1 boundary, rollup yields 2 -- if tier/boundary recording ran per-index
        // instead of once for the first contributing index, the tier counter would bump by 2 and
        // the histogram would also record the rollup's 2-boundary sample.
        stubVisibleIndexMetas(BASE_INDEX_META_ID, ROLLUP_INDEX_META_ID);
        BoundaryPlannerResult baseResult = new BoundaryPlannerResult(List.of(bigintTuple(50)));
        BoundaryPlannerResult rollupResult = new BoundaryPlannerResult(List.of(bigintTuple(10), bigintTuple(20)));
        MetaTierSampler metaTier = (request, requestedTabletCount) ->
                request.getSortKey().equals(BASE_SORT_KEY) ? baseResult : rollupResult;
        Sampler dataTier = request -> {
            throw new StarRocksException("dataTier should not be called");
        };

        boolean savedHasInit = MetricRepo.hasInit;
        Histogram savedHistogram = MetricRepo.HISTO_TABLET_PRE_SPLIT_BOUNDARIES_PLANNED;
        LongCounterMetric savedSamplerInvocations = MetricRepo.COUNTER_TABLET_PRE_SPLIT_SAMPLER_INVOCATIONS;
        MetricRepo.hasInit = true;
        MetricRepo.HISTO_TABLET_PRE_SPLIT_BOUNDARIES_PLANNED =
                new MetricRegistry().histogram("presubmit_records_tier_for_first_contributing_index_test");
        // recordSamplerInvocation() (called unconditionally at the top of preSubmit) needs this
        // non-null once hasInit is forced true; MetricRepo.init() is never run in this bare test.
        MetricRepo.COUNTER_TABLET_PRE_SPLIT_SAMPLER_INVOCATIONS =
                new LongCounterMetric("presubmit_records_tier_for_first_contributing_index_test_invocations",
                        MetricUnit.REQUESTS, "test-local sampler invocations");
        try {
            String tierLabel = DefaultPreSplitPipeline.TIER_LABEL_META_TIER;
            long baselineTierCount = MetricRepo.COUNTER_TABLET_PRE_SPLIT_TIER_USED.getMetric(tierLabel).getValue();

            TabletReshardJob fakeJob = mock(TabletReshardJob.class);
            try (MockedStatic<SplitTabletJobFactory> mocked = Mockito.mockStatic(SplitTabletJobFactory.class)) {
                mocked.when(() -> SplitTabletJobFactory.forExternalBoundaries(any(), any(), any()))
                        .thenReturn(fakeJob);

                DefaultPreSplitPipeline pipeline =
                        newPipeline(baseAndRollupTargets(), metaTier, dataTier, Clock.systemUTC());
                pipeline.preSubmit(sampleRequest, ACTIVE_COMPUTE_NODES, PRE_SUBMIT_TIMEOUT);
            }

            Assertions.assertEquals(baselineTierCount + 1,
                    MetricRepo.COUNTER_TABLET_PRE_SPLIT_TIER_USED.getMetric(tierLabel).getValue().longValue(),
                    "tier_used must be recorded exactly once (first contributing index), not once per index");
            Assertions.assertEquals(1, MetricRepo.HISTO_TABLET_PRE_SPLIT_BOUNDARIES_PLANNED.getCount(),
                    "boundaries_planned must be recorded exactly once (first contributing index)");
            Assertions.assertEquals(1, MetricRepo.HISTO_TABLET_PRE_SPLIT_BOUNDARIES_PLANNED.getSnapshot().getMax(),
                    "the recorded boundary count must be the base's (1), not the rollup's (2)");
        } finally {
            MetricRepo.hasInit = savedHasInit;
            MetricRepo.HISTO_TABLET_PRE_SPLIT_BOUNDARIES_PLANNED = savedHistogram;
            MetricRepo.COUNTER_TABLET_PRE_SPLIT_SAMPLER_INVOCATIONS = savedSamplerInvocations;
        }
    }

    @Test
    public void preSubmit_baseNoCutsRollupCuts_recordsTierForRollup() throws Exception {
        // The base's own sort key yields NO_SPLIT while the rollup still produces cuts -- a
        // real (rollup-only) job is submitted, and the rollup must be the one recorded as the
        // first contributing index (not zero recordings, since it is not literally index 0).
        stubVisibleIndexMetas(BASE_INDEX_META_ID, ROLLUP_INDEX_META_ID);
        BoundaryPlannerResult rollupResult = new BoundaryPlannerResult(List.of(bigintTuple(10), bigintTuple(20)));
        MetaTierSampler metaTier = (request, requestedTabletCount) ->
                request.getSortKey().equals(BASE_SORT_KEY) ? BoundaryPlannerResult.NO_SPLIT : rollupResult;
        Sampler dataTier = request -> {
            throw new StarRocksException("dataTier should not be called");
        };

        boolean savedHasInit = MetricRepo.hasInit;
        Histogram savedHistogram = MetricRepo.HISTO_TABLET_PRE_SPLIT_BOUNDARIES_PLANNED;
        LongCounterMetric savedSamplerInvocations = MetricRepo.COUNTER_TABLET_PRE_SPLIT_SAMPLER_INVOCATIONS;
        MetricRepo.hasInit = true;
        MetricRepo.HISTO_TABLET_PRE_SPLIT_BOUNDARIES_PLANNED =
                new MetricRegistry().histogram("presubmit_base_no_cuts_rollup_cuts_test");
        MetricRepo.COUNTER_TABLET_PRE_SPLIT_SAMPLER_INVOCATIONS =
                new LongCounterMetric("presubmit_base_no_cuts_rollup_cuts_test_invocations",
                        MetricUnit.REQUESTS, "test-local sampler invocations");
        try {
            String tierLabel = DefaultPreSplitPipeline.TIER_LABEL_META_TIER;
            long baselineTierCount = MetricRepo.COUNTER_TABLET_PRE_SPLIT_TIER_USED.getMetric(tierLabel).getValue();

            TabletReshardJob fakeJob = mock(TabletReshardJob.class);
            try (MockedStatic<SplitTabletJobFactory> mocked = Mockito.mockStatic(SplitTabletJobFactory.class)) {
                mocked.when(() -> SplitTabletJobFactory.forExternalBoundaries(
                                eq(database), eq(table), any()))
                        .thenReturn(fakeJob);

                DefaultPreSplitPipeline pipeline =
                        newPipeline(baseAndRollupTargets(), metaTier, dataTier, Clock.systemUTC());
                Optional<PreSplitPipeline.PreparedReshardJob> prepared =
                        pipeline.preSubmit(sampleRequest, ACTIVE_COMPUTE_NODES, PRE_SUBMIT_TIMEOUT);

                Assertions.assertTrue(prepared.isPresent(),
                        "rollup-only cuts must still submit (allowed base-no-cut/rollup-cut)");
            }

            Assertions.assertEquals(baselineTierCount + 1,
                    MetricRepo.COUNTER_TABLET_PRE_SPLIT_TIER_USED.getMetric(tierLabel).getValue().longValue(),
                    "tier_used must be recorded once for the rollup, the first (and only) contributing index");
            Assertions.assertEquals(1, MetricRepo.HISTO_TABLET_PRE_SPLIT_BOUNDARIES_PLANNED.getCount(),
                    "boundaries_planned must be recorded once for the rollup, not skipped");
            Assertions.assertEquals(2, MetricRepo.HISTO_TABLET_PRE_SPLIT_BOUNDARIES_PLANNED.getSnapshot().getMax(),
                    "the recorded boundary count must be the rollup's (2)");
        } finally {
            MetricRepo.hasInit = savedHasInit;
            MetricRepo.HISTO_TABLET_PRE_SPLIT_BOUNDARIES_PLANNED = savedHistogram;
            MetricRepo.COUNTER_TABLET_PRE_SPLIT_SAMPLER_INVOCATIONS = savedSamplerInvocations;
        }
    }

    @Test
    public void forLoadKindInsertFromTableSinglePartitionForcesDataTier() {
        // Unpartitioned OlapTable; forLoadKind with INSERT_FROM_TABLE must install a
        // meta-tier stub that throws MetaTierUnavailableException — the OLAP source
        // has no Parquet/ORC footer so the meta tier is never usable for this load kind.
        PartitionInfo partitionInfo = mock(PartitionInfo.class);
        when(partitionInfo.isPartitioned()).thenReturn(false);
        when(table.getPartitionInfo()).thenReturn(partitionInfo);

        DefaultPreSplitPipeline pipeline = DefaultPreSplitPipeline.forLoadKind(
                database, table, singleBaseTarget(), FILE_TOTAL_BYTES, LoadKind.INSERT_FROM_TABLE, null, false);

        Assertions.assertThrows(MetaTierUnavailableException.class,
                () -> pipeline.getMetaTierSamplerForTest().tryPlan(sampleRequest, 3),
                "INSERT_FROM_TABLE must force data tier via MetaTierUnavailableException");
    }

    @Test
    public void sampleSubqueryExecutorForInsertFromTableIsTableExecutor() {
        SampleSubqueryExecutor executor = DefaultPreSplitPipeline.sampleSubqueryExecutorFor(LoadKind.INSERT_FROM_TABLE);
        Assertions.assertInstanceOf(InsertFromTableSampleSubqueryExecutor.class, executor,
                "INSERT_FROM_TABLE load kind must produce an InsertFromTableSampleSubqueryExecutor");
    }

    @Test
    public void samplerFactoriesRejectMvRefresh() {
        // An incremental MV refresh is served by the derived tier, which is chosen before any sampler is
        // built, so reaching either factory with that load kind means the routing broke. Both factories
        // switch exhaustively over LoadKind, so this also pins that neither grew a silent default branch.
        Assertions.assertThrows(IllegalStateException.class,
                () -> DefaultPreSplitPipeline.sampleSubqueryExecutorFor(LoadKind.MV_REFRESH),
                "MV_REFRESH must never resolve a sample sub-query executor");
    }

    // ---------- preSubmit: derived tier ----------

    /**
     * A derived pipeline whose sampler tiers fail the test if reached: the derived path must never
     * consult one, so a routing regression surfaces here rather than as a silent sample.
     */
    private DefaultPreSplitPipeline newDerivedPipeline(List<IndexPreSplitTarget> indexTargets,
            DerivedBoundarySource derivedBoundarySource) {
        return new DefaultPreSplitPipeline(
                (request, requestedTabletCount) -> {
                    throw new AssertionError("meta tier must not be invoked on the derived path");
                },
                request -> {
                    throw new AssertionError("data tier must not be invoked on the derived path");
                },
                tabletReshardJobManager, database, table, indexTargets, FILE_TOTAL_BYTES,
                POLL_INTERVAL, Clock.systemUTC(), null, derivedBoundarySource, /*estimateMayBeStale=*/ false);
    }

    @Test
    public void preSubmit_derivedSource_buildsJobFromItsCuts() throws Exception {
        // The source's cuts must reach the job verbatim: the derived tier has no sample to re-sort or
        // re-quantile, so anything that reshaped them here would silently move rows between tablets.
        DerivedBoundarySource derived = (indexTarget, requestedTabletCount) -> DerivedBoundarySource.Result.of(
                new BoundaryPlannerResult(List.of(bigintTuple(100), bigintTuple(200))));

        TabletReshardJob fakeJob = mock(TabletReshardJob.class);
        try (MockedStatic<SplitTabletJobFactory> mocked = Mockito.mockStatic(SplitTabletJobFactory.class)) {
            @SuppressWarnings("unchecked")
            ArgumentCaptor<Map<Long, List<TabletRange>>> mapCaptor = ArgumentCaptor.forClass(Map.class);
            mocked.when(() -> SplitTabletJobFactory.forExternalBoundaries(
                            eq(database), eq(table), mapCaptor.capture()))
                    .thenReturn(fakeJob);

            DefaultPreSplitPipeline pipeline = newDerivedPipeline(singleBaseTarget(), derived);
            Optional<PreSplitPipeline.PreparedReshardJob> prepared =
                    pipeline.preSubmit(sampleRequest, ACTIVE_COMPUTE_NODES, PRE_SUBMIT_TIMEOUT);

            Assertions.assertTrue(prepared.isPresent());
            Assertions.assertSame(fakeJob, prepared.get().payload());
            List<TabletRange> ranges = mapCaptor.getValue().get(OLD_TABLET_ID);
            Assertions.assertEquals(3, ranges.size(), "two cuts carve three tablets");
            Assertions.assertTrue(ranges.get(0).getRange().isMinimum());
            Assertions.assertEquals(bigintTuple(100), ranges.get(1).getRange().getLowerBound());
            Assertions.assertEquals(bigintTuple(200), ranges.get(1).getRange().getUpperBound());
            Assertions.assertTrue(ranges.get(2).getRange().isMaximum());
        }
    }

    @Test
    public void preSubmit_derivedSource_recordsDerivedTierWithoutSamplerInvocation() throws Exception {
        // The derived tier reads nothing, so counting it as a sampler invocation would make that metric
        // (and any sampler-failure ratio taken against it) describe runs that never sampled.
        DerivedBoundarySource derived = (indexTarget, requestedTabletCount) -> DerivedBoundarySource.Result.of(
                new BoundaryPlannerResult(List.of(bigintTuple(100), bigintTuple(200))));

        withTestLocalPreSplitMetrics("records_derived_tier", () -> {
            String tierLabel = DefaultPreSplitPipeline.TIER_LABEL_DERIVED_TIER;
            long baselineTierCount = MetricRepo.COUNTER_TABLET_PRE_SPLIT_TIER_USED.getMetric(tierLabel).getValue();

            TabletReshardJob fakeJob = mock(TabletReshardJob.class);
            PreSplitProfile profile = new PreSplitProfile();
            try (MockedStatic<SplitTabletJobFactory> mocked = Mockito.mockStatic(SplitTabletJobFactory.class)) {
                mocked.when(() -> SplitTabletJobFactory.forExternalBoundaries(any(), any(), any()))
                        .thenReturn(fakeJob);

                try (PreSplitProfile.Scope ignored =
                             PreSplitProfile.startAttempt(profile, LoadKind.MV_REFRESH)) {
                    newDerivedPipeline(singleBaseTarget(), derived)
                            .preSubmit(sampleRequest, ACTIVE_COMPUTE_NODES, PRE_SUBMIT_TIMEOUT);
                }
            }

            Assertions.assertEquals(0L, MetricRepo.COUNTER_TABLET_PRE_SPLIT_SAMPLER_INVOCATIONS.getValue().longValue(),
                    "a derived plan must not count as a sampler invocation");
            Assertions.assertEquals(baselineTierCount + 1,
                    MetricRepo.COUNTER_TABLET_PRE_SPLIT_TIER_USED.getMetric(tierLabel).getValue().longValue(),
                    "the derived tier must still report which tier produced the boundaries");
            Assertions.assertEquals(1, MetricRepo.HISTO_TABLET_PRE_SPLIT_BOUNDARIES_PLANNED.getCount());
            Assertions.assertEquals(2, MetricRepo.HISTO_TABLET_PRE_SPLIT_BOUNDARIES_PLANNED.getSnapshot().getMax());
            Assertions.assertEquals(DefaultPreSplitPipeline.TIER_LABEL_DERIVED_TIER,
                    profile.toRuntimeProfile().getInfoString("SourceTiers"));
            Assertions.assertEquals(FILE_TOTAL_BYTES,
                    profile.toRuntimeProfile().getCounter(PreSplitProfile.ESTIMATED_INPUT_BYTES).getValue());
            Assertions.assertEquals(2L,
                    profile.toRuntimeProfile().getCounter(PreSplitProfile.BOUNDARIES_PLANNED).getValue());
        });
    }

    @Test
    public void preSubmit_derivedSourceSkips_recordsTheSourcesOwnReason() throws Exception {
        // Losing the source's reason would leave the operator with the coordinator's generic
        // "no useful cuts" for a span that was measured and found too small to carve.
        DerivedBoundarySource derived = (indexTarget, requestedTabletCount) ->
                DerivedBoundarySource.Result.skipped(SkipReason.ROW_ID_SPAN_TOO_SMALL);

        withTestLocalPreSplitMetrics("source_skips", () -> {
            long baselineSkip = eligibilitySkipCount(SkipReason.ROW_ID_SPAN_TOO_SMALL);
            long baselineNoUsefulCuts = eligibilitySkipCount(SkipReason.NO_USEFUL_CUTS);
            long baselineSamplerFailed = samplerFailedCount(SkipReason.SAMPLE_FAILED);

            try (MockedStatic<SplitTabletJobFactory> mocked = Mockito.mockStatic(SplitTabletJobFactory.class)) {
                Optional<PreSplitPipeline.PreparedReshardJob> prepared =
                        newDerivedPipeline(singleBaseTarget(), derived)
                                .preSubmit(sampleRequest, ACTIVE_COMPUTE_NODES, PRE_SUBMIT_TIMEOUT);

                Assertions.assertTrue(prepared.isEmpty());
                mocked.verifyNoInteractions();
            }

            Assertions.assertEquals(baselineSkip + 1, eligibilitySkipCount(SkipReason.ROW_ID_SPAN_TOO_SMALL));
            Assertions.assertEquals(baselineNoUsefulCuts, eligibilitySkipCount(SkipReason.NO_USEFUL_CUTS),
                    "the source's reason must not degrade into the coordinator's generic one");
            Assertions.assertEquals(baselineSamplerFailed, samplerFailedCount(SkipReason.SAMPLE_FAILED),
                    "no sampler ran, so nothing belongs in the sampler-failure family");
        });
    }

    @Test
    public void preSubmit_derivedSourceThrows_recordsDerivationFailed() throws Exception {
        DerivedBoundarySource derived = (indexTarget, requestedTabletCount) -> {
            throw new IllegalStateException("simulated boundary-source failure");
        };

        withTestLocalPreSplitMetrics("source_throws", () -> {
            long baselineSkip = eligibilitySkipCount(SkipReason.DERIVATION_FAILED);
            long baselineSamplerFailed = samplerFailedCount(SkipReason.DERIVATION_FAILED);

            try (MockedStatic<SplitTabletJobFactory> mocked = Mockito.mockStatic(SplitTabletJobFactory.class)) {
                Optional<PreSplitPipeline.PreparedReshardJob> prepared =
                        newDerivedPipeline(singleBaseTarget(), derived)
                                .preSubmit(sampleRequest, ACTIVE_COMPUTE_NODES, PRE_SUBMIT_TIMEOUT);

                Assertions.assertTrue(prepared.isEmpty(), "a throwing source must not fail the load");
                mocked.verifyNoInteractions();
            }

            Assertions.assertEquals(baselineSkip + 1, eligibilitySkipCount(SkipReason.DERIVATION_FAILED));
            Assertions.assertEquals(baselineSamplerFailed, samplerFailedCount(SkipReason.DERIVATION_FAILED),
                    "a derived-tier throw is not a sampler failure");
        });
    }

    @Test
    public void preSubmit_derivedCutTypeMismatch_rejectedBeforeRangesAreBuilt() throws Exception {
        // The BE comparator orders boundaries against the stored key, so a cut of the wrong type would
        // mis-place rows. Nothing upstream sorts or type-checks derived cuts, hence the check here.
        Tuple varcharCut = new Tuple(List.of(Variant.of(VarcharType.VARCHAR, "100")));
        DerivedBoundarySource derived = (indexTarget, requestedTabletCount) ->
                DerivedBoundarySource.Result.of(new BoundaryPlannerResult(List.of(varcharCut)));

        assertDerivedCutsRejected("type_mismatch", derived);
    }

    @Test
    public void preSubmit_derivedCutsNotStrictlyIncreasing_rejectedBeforeRangesAreBuilt() throws Exception {
        // BoundaryPlannerResult only collapses ADJACENT duplicates, so a descending pair survives it and
        // would reach the job as an empty tablet wedged between two overlapping ones.
        DerivedBoundarySource derived = (indexTarget, requestedTabletCount) -> DerivedBoundarySource.Result.of(
                new BoundaryPlannerResult(List.of(bigintTuple(200), bigintTuple(100))));

        assertDerivedCutsRejected("not_increasing", derived);
    }

    /**
     * Asserts that {@code derived}'s cuts are rejected as unusable before any tablet range is built:
     * no job is assembled, no tier/boundary metric is recorded (both of which the pipeline writes only
     * once an index's ranges exist), and the skip is reported as a failed derivation.
     */
    private void assertDerivedCutsRejected(String metricNameSuffix, DerivedBoundarySource derived) throws Exception {
        withTestLocalPreSplitMetrics(metricNameSuffix, () -> {
            long baselineSkip = eligibilitySkipCount(SkipReason.DERIVATION_FAILED);

            try (MockedStatic<SplitTabletJobFactory> mocked = Mockito.mockStatic(SplitTabletJobFactory.class)) {
                Optional<PreSplitPipeline.PreparedReshardJob> prepared =
                        newDerivedPipeline(singleBaseTarget(), derived)
                                .preSubmit(sampleRequest, ACTIVE_COMPUTE_NODES, PRE_SUBMIT_TIMEOUT);

                Assertions.assertTrue(prepared.isEmpty());
                mocked.verifyNoInteractions();
            }

            Assertions.assertEquals(baselineSkip + 1, eligibilitySkipCount(SkipReason.DERIVATION_FAILED));
            Assertions.assertEquals(0, MetricRepo.HISTO_TABLET_PRE_SPLIT_BOUNDARIES_PLANNED.getCount(),
                    "validation must reject the cuts before the pipeline builds and records any range");
        });
    }

    private static final long TWO_GIB = 2L * DebugUtil.GIGABYTE;

    /** Meta tier that always falls through to the data tier. */
    private static MetaTierSampler metaTierAlwaysUnavailable() {
        return (request, requestedTabletCount) -> {
            throw new MetaTierUnavailableException("test: meta tier unavailable");
        };
    }

    /** Data tier returning four distinct tuples, with the estimate for call i taken from {@code estimates}. */
    private static Sampler countingDataTier(AtomicInteger calls, long... estimates) {
        return request -> {
            int call = calls.getAndIncrement();
            return new SampleSet(
                    List.of(bigintTuple(10), bigintTuple(20), bigintTuple(30), bigintTuple(40)),
                    new Estimates(estimates[Math.min(call, estimates.length - 1)], 4L));
        };
    }

    @Test
    public void preSubmit_baseBelowTheFloorPreparesNoJob() throws Exception {
        Config.tablet_reshard_min_split_size = TWO_GIB;
        long floor = TabletPreSplitCoordinator.preSplitFloorBytes(table);
        stubVisibleIndexMetas(BASE_INDEX_META_ID, ROLLUP_INDEX_META_ID);
        AtomicInteger calls = new AtomicInteger();

        withTestLocalPreSplitMetrics("base_below_floor", () -> {
            String dataTier = DefaultPreSplitPipeline.TIER_LABEL_DATA_TIER;
            long baselineSkip = eligibilitySkipCount(SkipReason.INPUT_TOO_SMALL);
            long baselineTier = MetricRepo.COUNTER_TABLET_PRE_SPLIT_TIER_USED.getMetric(dataTier).getValue();

            try (MockedStatic<SplitTabletJobFactory> factory = Mockito.mockStatic(SplitTabletJobFactory.class)) {
                DefaultPreSplitPipeline pipeline = newPipeline(baseAndRollupTargets(), metaTierAlwaysUnavailable(),
                        countingDataTier(calls, floor - 1), Clock.systemUTC());
                Optional<PreSplitPipeline.PreparedReshardJob> prepared =
                        pipeline.preSubmit(sampleRequest, ACTIVE_COMPUTE_NODES, PRE_SUBMIT_TIMEOUT);

                Assertions.assertTrue(prepared.isEmpty());
                Assertions.assertEquals(SkipReason.INPUT_TOO_SMALL, pipeline.emptyPreSubmitReason());
                Assertions.assertEquals(1, calls.get(), "the rollup must not be sampled once the base is too small");
                factory.verifyNoInteractions();
            }

            Assertions.assertEquals(baselineSkip + 1, eligibilitySkipCount(SkipReason.INPUT_TOO_SMALL));
            Assertions.assertEquals(0, MetricRepo.HISTO_TABLET_PRE_SPLIT_BOUNDARIES_PLANNED.getCount());
            Assertions.assertEquals(baselineTier,
                    MetricRepo.COUNTER_TABLET_PRE_SPLIT_TIER_USED.getMetric(dataTier).getValue().longValue());
        });
    }

    @Test
    public void preSubmit_baseAtTheFloorStillPlans() throws Exception {
        Config.tablet_reshard_min_split_size = TWO_GIB;
        long floor = TabletPreSplitCoordinator.preSplitFloorBytes(table);
        stubVisibleIndexMetas(BASE_INDEX_META_ID, ROLLUP_INDEX_META_ID);
        AtomicInteger calls = new AtomicInteger();

        withTestLocalPreSplitMetrics("base_at_floor", () -> {
            long baselineSkip = eligibilitySkipCount(SkipReason.INPUT_TOO_SMALL);
            TabletReshardJob fakeJob = mock(TabletReshardJob.class);
            try (MockedStatic<SplitTabletJobFactory> factory = Mockito.mockStatic(SplitTabletJobFactory.class)) {
                factory.when(() -> SplitTabletJobFactory.forExternalBoundaries(
                        eq(database), eq(table), any())).thenReturn(fakeJob);

                Optional<PreSplitPipeline.PreparedReshardJob> prepared =
                        newPipeline(baseAndRollupTargets(), metaTierAlwaysUnavailable(),
                                countingDataTier(calls, floor), Clock.systemUTC())
                                .preSubmit(sampleRequest, ACTIVE_COMPUTE_NODES, PRE_SUBMIT_TIMEOUT);

                Assertions.assertTrue(prepared.isPresent());
                Assertions.assertSame(fakeJob, prepared.get().payload());
                factory.verify(() -> SplitTabletJobFactory.forExternalBoundaries(
                        eq(database), eq(table), any()), Mockito.times(1));
            }
            Assertions.assertEquals(2, calls.get());
            Assertions.assertEquals(baselineSkip, eligibilitySkipCount(SkipReason.INPUT_TOO_SMALL));
        });
    }

    @Test
    public void preSubmit_aStaleEstimateBelowTheFloorStillPlans() throws Exception {
        // The same base sample as preSubmit_baseBelowTheFloorPreparesNoJob, but the load's estimate may predate
        // its source's latest load, so the sample derived from it is not held to the floor.
        Config.tablet_reshard_min_split_size = TWO_GIB;
        long floor = TabletPreSplitCoordinator.preSplitFloorBytes(table);
        stubVisibleIndexMetas(BASE_INDEX_META_ID, ROLLUP_INDEX_META_ID);
        AtomicInteger calls = new AtomicInteger();

        withTestLocalPreSplitMetrics("stale_base_below_floor", () -> {
            long baselineSkip = eligibilitySkipCount(SkipReason.INPUT_TOO_SMALL);
            TabletReshardJob fakeJob = mock(TabletReshardJob.class);
            try (MockedStatic<SplitTabletJobFactory> factory = Mockito.mockStatic(SplitTabletJobFactory.class)) {
                factory.when(() -> SplitTabletJobFactory.forExternalBoundaries(
                        eq(database), eq(table), any())).thenReturn(fakeJob);
                DefaultPreSplitPipeline pipeline = new DefaultPreSplitPipeline(
                        metaTierAlwaysUnavailable(), countingDataTier(calls, floor - 1), tabletReshardJobManager,
                        database, table, baseAndRollupTargets(), FILE_TOTAL_BYTES, POLL_INTERVAL, Clock.systemUTC(),
                        null, /*derivedBoundarySource=*/ null, /*estimateMayBeStale=*/ true);

                Optional<PreSplitPipeline.PreparedReshardJob> prepared =
                        pipeline.preSubmit(sampleRequest, ACTIVE_COMPUTE_NODES, PRE_SUBMIT_TIMEOUT);

                Assertions.assertTrue(prepared.isPresent());
                Assertions.assertSame(fakeJob, prepared.get().payload());
            }
            Assertions.assertEquals(2, calls.get());
            Assertions.assertEquals(baselineSkip, eligibilitySkipCount(SkipReason.INPUT_TOO_SMALL));
        });
    }

    @Test
    public void preSubmit_aRollupBelowTheFloorDoesNotDiscardTheJob() throws Exception {
        Config.tablet_reshard_min_split_size = TWO_GIB;
        long floor = TabletPreSplitCoordinator.preSplitFloorBytes(table);
        stubVisibleIndexMetas(BASE_INDEX_META_ID, ROLLUP_INDEX_META_ID);
        AtomicInteger calls = new AtomicInteger();

        withTestLocalPreSplitMetrics("rollup_below_floor", () -> {
            long baselineSkip = eligibilitySkipCount(SkipReason.INPUT_TOO_SMALL);
            TabletReshardJob fakeJob = mock(TabletReshardJob.class);
            try (MockedStatic<SplitTabletJobFactory> factory = Mockito.mockStatic(SplitTabletJobFactory.class)) {
                @SuppressWarnings("unchecked")
                ArgumentCaptor<Map<Long, List<TabletRange>>> mapCaptor = ArgumentCaptor.forClass(Map.class);
                factory.when(() -> SplitTabletJobFactory.forExternalBoundaries(
                        eq(database), eq(table), mapCaptor.capture())).thenReturn(fakeJob);

                Optional<PreSplitPipeline.PreparedReshardJob> prepared =
                        newPipeline(baseAndRollupTargets(), metaTierAlwaysUnavailable(),
                                countingDataTier(calls, floor, floor - 1), Clock.systemUTC())
                                .preSubmit(sampleRequest, ACTIVE_COMPUTE_NODES, PRE_SUBMIT_TIMEOUT);

                Assertions.assertTrue(prepared.isPresent());
                Assertions.assertEquals(Set.of(OLD_TABLET_ID, ROLLUP_TABLET_ID), mapCaptor.getValue().keySet());
            }
            Assertions.assertEquals(baselineSkip, eligibilitySkipCount(SkipReason.INPUT_TOO_SMALL));
        });
    }

    @Test
    public void preSubmit_aRepeatCallDoesNotReportAStaleFloorSkip() throws Exception {
        Config.tablet_reshard_min_split_size = TWO_GIB;
        long floor = TabletPreSplitCoordinator.preSplitFloorBytes(table);
        AtomicInteger calls = new AtomicInteger();
        Sampler dataTier = request -> calls.getAndIncrement() == 0
                ? new SampleSet(List.of(bigintTuple(10), bigintTuple(20)), new Estimates(floor - 1, 2L))
                : new SampleSet(List.of(), List.of(), Estimates.ZERO);

        withTestLocalPreSplitMetrics("repeat_call", () -> {
            DefaultPreSplitPipeline pipeline =
                    newPipeline(metaTierAlwaysUnavailable(), dataTier, Clock.systemUTC());

            try (MockedStatic<SplitTabletJobFactory> factory = Mockito.mockStatic(SplitTabletJobFactory.class)) {
                factory.when(() -> SplitTabletJobFactory.forExternalBoundaries(any(), any(), any()))
                        .thenReturn(mock(TabletReshardJob.class));
                Assertions.assertTrue(
                        pipeline.preSubmit(sampleRequest, ACTIVE_COMPUTE_NODES, PRE_SUBMIT_TIMEOUT).isEmpty());
                Assertions.assertEquals(SkipReason.INPUT_TOO_SMALL, pipeline.emptyPreSubmitReason());
                Assertions.assertTrue(
                        pipeline.preSubmit(sampleRequest, ACTIVE_COMPUTE_NODES, PRE_SUBMIT_TIMEOUT).isEmpty());
                Assertions.assertEquals(SkipReason.NO_USEFUL_CUTS, pipeline.emptyPreSubmitReason());
            }
        });
    }

    @Test
    public void preSubmit_anEmptySampleIsNotHeldToTheFloor() throws Exception {
        // Single base target only: with rollups the existing loop goes on to them after an empty base sample.
        Config.tablet_reshard_min_split_size = TWO_GIB;
        Sampler dataTier = request -> new SampleSet(List.of(), List.of(), Estimates.ZERO);

        withTestLocalPreSplitMetrics("empty_sample", () -> {
            long baselineSkip = eligibilitySkipCount(SkipReason.INPUT_TOO_SMALL);
            DefaultPreSplitPipeline pipeline =
                    newPipeline(metaTierAlwaysUnavailable(), dataTier, Clock.systemUTC());

            Assertions.assertTrue(pipeline.preSubmit(sampleRequest, ACTIVE_COMPUTE_NODES, PRE_SUBMIT_TIMEOUT).isEmpty());
            Assertions.assertEquals(SkipReason.NO_USEFUL_CUTS, pipeline.emptyPreSubmitReason());
            Assertions.assertEquals(baselineSkip, eligibilitySkipCount(SkipReason.INPUT_TOO_SMALL));
        });
    }

    @Test
    public void preSubmit_derivedSourceIsNotHeldToThePreSplitFloor() throws Exception {
        Config.tablet_reshard_min_split_size = TWO_GIB;
        DerivedBoundarySource derived = (indexTarget, requestedTabletCount) -> DerivedBoundarySource.Result.of(
                new BoundaryPlannerResult(List.of(bigintTuple(100), bigintTuple(200))));

        withTestLocalPreSplitMetrics("derived_floor", () -> {
            long baselineSkip = eligibilitySkipCount(SkipReason.INPUT_TOO_SMALL);
            TabletReshardJob fakeJob = mock(TabletReshardJob.class);
            try (MockedStatic<SplitTabletJobFactory> factory = Mockito.mockStatic(SplitTabletJobFactory.class)) {
                factory.when(() -> SplitTabletJobFactory.forExternalBoundaries(
                        eq(database), eq(table), any())).thenReturn(fakeJob);

                Optional<PreSplitPipeline.PreparedReshardJob> prepared =
                        newDerivedPipeline(singleBaseTarget(), derived)
                                .preSubmit(sampleRequest, ACTIVE_COMPUTE_NODES, PRE_SUBMIT_TIMEOUT);

                Assertions.assertTrue(prepared.isPresent());
            }
            Assertions.assertEquals(baselineSkip, eligibilitySkipCount(SkipReason.INPUT_TOO_SMALL));
        });
    }

    private static long eligibilitySkipCount(SkipReason reason) {
        return MetricRepo.COUNTER_TABLET_PRE_SPLIT_ELIGIBILITY_SKIPPED
                .getMetric(reason.name().toLowerCase()).getValue();
    }

    private static long samplerFailedCount(SkipReason reason) {
        return MetricRepo.COUNTER_TABLET_PRE_SPLIT_SAMPLER_FAILED
                .getMetric(reason.name().toLowerCase()).getValue();
    }

    /**
     * Runs {@code assertion} with metric recording switched on and the two mutable pre-split metrics
     * the pipeline writes replaced by test-local instances. {@code MetricRepo.init()} never runs in this
     * bare test, so those globals are null and would NPE as soon as {@code hasInit} is forced true; the
     * test-local instances also start at zero, which is what makes "the sampler was never invoked"
     * observable.
     */
    private void withTestLocalPreSplitMetrics(String metricNameSuffix, MetricAssertion assertion) throws Exception {
        boolean savedHasInit = MetricRepo.hasInit;
        Histogram savedHistogram = MetricRepo.HISTO_TABLET_PRE_SPLIT_BOUNDARIES_PLANNED;
        LongCounterMetric savedSamplerInvocations = MetricRepo.COUNTER_TABLET_PRE_SPLIT_SAMPLER_INVOCATIONS;
        MetricRepo.hasInit = true;
        MetricRepo.HISTO_TABLET_PRE_SPLIT_BOUNDARIES_PLANNED =
                new MetricRegistry().histogram("derived_tier_" + metricNameSuffix + "_test");
        MetricRepo.COUNTER_TABLET_PRE_SPLIT_SAMPLER_INVOCATIONS = new LongCounterMetric(
                "derived_tier_" + metricNameSuffix + "_test_invocations",
                MetricUnit.REQUESTS, "test-local sampler invocations");
        try {
            assertion.run();
        } finally {
            MetricRepo.hasInit = savedHasInit;
            MetricRepo.HISTO_TABLET_PRE_SPLIT_BOUNDARIES_PLANNED = savedHistogram;
            MetricRepo.COUNTER_TABLET_PRE_SPLIT_SAMPLER_INVOCATIONS = savedSamplerInvocations;
        }
    }

    /** Assertion body run by {@link #withTestLocalPreSplitMetrics}. */
    @FunctionalInterface
    private interface MetricAssertion {
        void run() throws Exception;
    }

    /** A test-only {@link Clock} whose "now" advances only when callers say so. */
    private static final class AdvanceableClock extends Clock {
        private Instant now;

        AdvanceableClock(Instant start) {
            this.now = start;
        }

        @Override
        public ZoneId getZone() {
            return ZoneId.systemDefault();
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }

        void advance(Duration delta) {
            now = now.plus(delta);
        }
    }
}
