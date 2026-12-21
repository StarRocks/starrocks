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
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.Tablet;
import com.starrocks.common.Config;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.TimeoutException;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.metric.LongCounterMetric;
import com.starrocks.metric.Metric.MetricUnit;
import com.starrocks.metric.MetricRepo;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.type.IntegerType;
import com.starrocks.type.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;

import static com.starrocks.alter.reshard.presplit.PresplitTestSupport.DUMMY_CONTEXT;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class TabletPreSplitCoordinatorTest {

    private static final long PARTITION_ID = 10001L;
    private static final long BASE_INDEX_META_ID = 200L;
    private static final long ROLLUP_INDEX_META_ID = 201L;

    private Database database;
    private OlapTable table;
    private PhysicalPartition partition;
    private MaterializedIndex baseIndex;

    private boolean savedConfigInsertFromFiles;
    private boolean savedConfigBrokerLoad;
    private boolean savedConfigMvRefresh;
    private long savedConfigReshardTargetSize;
    private int savedConfigReshardMaxSplitCount;
    private long savedConfigReshardMinSplitSize;
    private long savedConfigSampleByteLimit;
    private long savedConfigPreSplitTargetSize;

    @BeforeEach
    public void setUp() {
        savedConfigInsertFromFiles = Config.enable_tablet_pre_split_for_insert_from_files;
        savedConfigBrokerLoad = Config.enable_tablet_pre_split_for_broker_load;
        savedConfigMvRefresh = Config.enable_tablet_pre_split_for_mv_refresh;
        savedConfigReshardTargetSize = Config.tablet_reshard_target_size;
        savedConfigReshardMaxSplitCount = Config.tablet_reshard_max_split_count;
        savedConfigReshardMinSplitSize = Config.tablet_reshard_min_split_size;
        savedConfigSampleByteLimit = Config.tablet_pre_split_sample_byte_limit;
        savedConfigPreSplitTargetSize = Config.tablet_pre_split_target_size;
        Config.enable_tablet_pre_split_for_insert_from_files = true;
        Config.enable_tablet_pre_split_for_broker_load = false;
        Config.enable_tablet_pre_split_for_mv_refresh = false;
        // Pin tablet-count-selection inputs so the test arithmetic stays valid if defaults move.
        Config.tablet_reshard_target_size = 10L * DebugUtil.GIGABYTE;
        Config.tablet_reshard_max_split_count = 1024;
        Config.tablet_reshard_min_split_size = 2L * DebugUtil.GIGABYTE;
        Config.tablet_pre_split_sample_byte_limit = 16L * DebugUtil.MEGABYTE;

        // Bind a fresh ConnectContext so the coordinator's session-var check finds one.
        ConnectContext connectContext = new ConnectContext();
        SessionVariable sessionVariable = new SessionVariable();
        sessionVariable.setEnableTabletPreSplit(true);
        connectContext.setSessionVariable(sessionVariable);
        connectContext.setThreadLocalInfo();

        database = mock(Database.class);
        when(database.getId()).thenReturn(100L);
        baseIndex = mock(MaterializedIndex.class);
        when(baseIndex.getMetaId()).thenReturn(BASE_INDEX_META_ID);
        when(baseIndex.getTablets()).thenReturn(List.of(mock(Tablet.class)));
        when(baseIndex.getRowCount()).thenReturn(0L);

        partition = mock(PhysicalPartition.class);
        when(partition.getIndex(BASE_INDEX_META_ID)).thenReturn(baseIndex);
        // Default: base index only, visible to resolveVisibleIndexTargets. Tests that add a
        // rollup override this via stubRollupIndex(...).
        when(partition.getLatestMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE))
                .thenReturn(List.of(baseIndex));

        table = mock(OlapTable.class);
        when(table.getId()).thenReturn(101L);
        when(table.isRangeDistribution()).thenReturn(true);
        when(table.getState()).thenReturn(OlapTable.OlapTableState.NORMAL);
        when(table.getVisibleIndexMetas()).thenReturn(List.of(mock(MaterializedIndexMeta.class)));
        when(table.getBaseIndexMetaId()).thenReturn(BASE_INDEX_META_ID);
        when(table.getPhysicalPartition(PARTITION_ID)).thenReturn(partition);
        Column scalarKey = mock(Column.class);
        Type scalarType = IntegerType.BIGINT;
        when(scalarKey.getType()).thenReturn(scalarType);
        // Stub the sort-key path the coordinator uses (MetaUtils.getRangeDistributionColumns →
        // table.getIndexMetaByMetaId(...).getSchema/getSortKeyIdxes). Default to a single scalar
        // sort-key column; individual tests override via stubSortKeyColumns(...).
        stubSortKeyColumns(scalarKey);
    }

    /**
     * Stub the indexMeta the coordinator's sort-key accessor walks
     * ({@link MetaUtils#getRangeDistributionColumns}) so it yields {@code columns}
     * as the sort-key column list. The schema is {@code columns} verbatim and
     * {@code sortKeyIdxes} indexes them in order — the production accessor
     * prefers this path over the isKey() fallback so we don't stub the latter.
     */
    private void stubSortKeyColumns(Column... columns) {
        List<Integer> sortKeyIdxes = new java.util.ArrayList<>(columns.length);
        for (int columnIndex = 0; columnIndex < columns.length; columnIndex++) {
            sortKeyIdxes.add(columnIndex);
        }
        MaterializedIndexMeta indexMeta = mock(MaterializedIndexMeta.class);
        when(indexMeta.getSchema()).thenReturn(List.of(columns));
        when(indexMeta.getSortKeyIdxes()).thenReturn(sortKeyIdxes);
        when(table.getIndexMetaByMetaId(BASE_INDEX_META_ID)).thenReturn(indexMeta);
    }

    /**
     * Add a visible rollup index (alongside the default base index) with {@code tabletCount}
     * tablets and {@code sortKeyColumns} as its sort key, mirroring {@link #stubSortKeyColumns}
     * for the base index. Overrides the default {@code partition.getLatestMaterializedIndices}
     * stub so both indices are visible to {@link PreSplitTargets#resolveVisibleIndexTargets}.
     */
    private void stubRollupIndex(int tabletCount, Column... sortKeyColumns) {
        List<Integer> sortKeyIdxes = new java.util.ArrayList<>(sortKeyColumns.length);
        for (int columnIndex = 0; columnIndex < sortKeyColumns.length; columnIndex++) {
            sortKeyIdxes.add(columnIndex);
        }
        MaterializedIndexMeta rollupIndexMeta = mock(MaterializedIndexMeta.class);
        when(rollupIndexMeta.getSchema()).thenReturn(List.of(sortKeyColumns));
        when(rollupIndexMeta.getSortKeyIdxes()).thenReturn(sortKeyIdxes);
        when(table.getIndexMetaByMetaId(ROLLUP_INDEX_META_ID)).thenReturn(rollupIndexMeta);

        MaterializedIndex rollupIndex = mock(MaterializedIndex.class);
        when(rollupIndex.getMetaId()).thenReturn(ROLLUP_INDEX_META_ID);
        List<Tablet> tablets = new java.util.ArrayList<>(tabletCount);
        for (int tabletIndex = 0; tabletIndex < tabletCount; tabletIndex++) {
            tablets.add(mock(Tablet.class));
        }
        when(rollupIndex.getTablets()).thenReturn(tablets);

        when(partition.getLatestMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE))
                .thenReturn(List.of(baseIndex, rollupIndex));
    }

    @AfterEach
    public void tearDown() {
        ConnectContext.remove();
        Config.enable_tablet_pre_split_for_insert_from_files = savedConfigInsertFromFiles;
        Config.enable_tablet_pre_split_for_broker_load = savedConfigBrokerLoad;
        Config.enable_tablet_pre_split_for_mv_refresh = savedConfigMvRefresh;
        Config.tablet_reshard_target_size = savedConfigReshardTargetSize;
        Config.tablet_reshard_max_split_count = savedConfigReshardMaxSplitCount;
        Config.tablet_reshard_min_split_size = savedConfigReshardMinSplitSize;
        Config.tablet_pre_split_sample_byte_limit = savedConfigSampleByteLimit;
        Config.tablet_pre_split_target_size = savedConfigPreSplitTargetSize;
    }

    private PreSplitOutcome invokeMaybeAct() {
        return TabletPreSplitCoordinator.maybeAct(
                database, table, PARTITION_ID, DUMMY_CONTEXT, LoadKind.INSERT_FROM_FILES, /*sessionPreSplitEnabled*/ null);
    }

    private static void assertSkipped(PreSplitOutcome outcome, SkipReason expected) {
        Assertions.assertInstanceOf(PreSplitOutcome.Skipped.class, outcome,
                "expected Skipped(" + expected + "), got: " + outcome);
        Assertions.assertEquals(expected, ((PreSplitOutcome.Skipped) outcome).reason());
    }

    @Test
    public void testHappyPathReturnsEligible() {
        Assertions.assertInstanceOf(PreSplitOutcome.Eligible.class, invokeMaybeAct());
    }

    @Test
    public void testInsertCallSkippedWhenInsertConfigOff() {
        Config.enable_tablet_pre_split_for_insert_from_files = false;
        Config.enable_tablet_pre_split_for_broker_load = false;

        assertSkipped(invokeMaybeAct(), SkipReason.DISABLED_BY_CONFIG);
    }

    @Test
    public void testInsertCallSkippedWhenOnlyBrokerConfigOn() {
        // Operator enabled Broker Load only; an INSERT-from-FILES call must still be gated off.
        Config.enable_tablet_pre_split_for_insert_from_files = false;
        Config.enable_tablet_pre_split_for_broker_load = true;

        assertSkipped(invokeMaybeAct(), SkipReason.DISABLED_BY_CONFIG);
    }

    @Test
    public void testBrokerLoadCallReturnsEligibleWithOnlyBrokerConfigOn() {
        Config.enable_tablet_pre_split_for_insert_from_files = false;
        Config.enable_tablet_pre_split_for_broker_load = true;

        PreSplitOutcome outcome = TabletPreSplitCoordinator.maybeAct(
                database, table, PARTITION_ID, DUMMY_CONTEXT, LoadKind.BROKER_LOAD, /*sessionPreSplitEnabled*/ null);
        Assertions.assertInstanceOf(PreSplitOutcome.Eligible.class, outcome);
    }

    @Test
    public void testBrokerLoadCallSkippedWhenOnlyInsertConfigOn() {
        // And the inverse: a Broker Load call is gated off if only INSERT is enabled.
        Config.enable_tablet_pre_split_for_insert_from_files = true;
        Config.enable_tablet_pre_split_for_broker_load = false;

        PreSplitOutcome outcome = TabletPreSplitCoordinator.maybeAct(
                database, table, PARTITION_ID, DUMMY_CONTEXT, LoadKind.BROKER_LOAD, /*sessionPreSplitEnabled*/ null);
        assertSkipped(outcome, SkipReason.DISABLED_BY_CONFIG);
    }

    @Test
    public void testMvRefreshCallReturnsEligibleWithOnlyMvRefreshConfigOn() {
        // An incremental MV refresh is gated by its own flag, so operators can turn pre-split off for
        // refreshes without giving it up for user INSERTs.
        Config.enable_tablet_pre_split_for_insert_from_files = false;
        Config.enable_tablet_pre_split_for_mv_refresh = true;

        PreSplitOutcome outcome = TabletPreSplitCoordinator.maybeAct(
                database, table, PARTITION_ID, DUMMY_CONTEXT, LoadKind.MV_REFRESH, /*sessionPreSplitEnabled*/ null);
        Assertions.assertInstanceOf(PreSplitOutcome.Eligible.class, outcome);
    }

    @Test
    public void testMvRefreshCallSkippedWhenOnlyInsertConfigOn() {
        // And the inverse, so enabling the INSERT paths cannot silently enable MV refreshes.
        Config.enable_tablet_pre_split_for_insert_from_files = true;
        Config.enable_tablet_pre_split_for_mv_refresh = false;

        PreSplitOutcome outcome = TabletPreSplitCoordinator.maybeAct(
                database, table, PARTITION_ID, DUMMY_CONTEXT, LoadKind.MV_REFRESH, /*sessionPreSplitEnabled*/ null);
        assertSkipped(outcome, SkipReason.DISABLED_BY_CONFIG);
    }

    @Test
    public void testMvRefreshCallSkippedWhenSessionVariableOff() {
        Config.enable_tablet_pre_split_for_mv_refresh = true;
        ConnectContext.get().getSessionVariable().setEnableTabletPreSplit(false);

        PreSplitOutcome outcome = TabletPreSplitCoordinator.maybeAct(
                database, table, PARTITION_ID, DUMMY_CONTEXT, LoadKind.MV_REFRESH, /*sessionPreSplitEnabled*/ null);
        assertSkipped(outcome, SkipReason.DISABLED_BY_SESSION);
    }

    @Test
    public void testSessionVariableOffSkipped() {
        ConnectContext.get().getSessionVariable().setEnableTabletPreSplit(false);

        assertSkipped(invokeMaybeAct(), SkipReason.DISABLED_BY_SESSION);
    }

    @Test
    public void testResolvedOptOutBeatsAnOptedInBoundSession() {
        // A deferred load resolves this gate from the value its session held when the statement was
        // accepted. The session bound here is the submitter's own live one, which it is free to SET
        // again while the job sits pending; the resolved value is what must decide.
        ConnectContext.get().getSessionVariable().setEnableTabletPreSplit(true);

        assertSkipped(TabletPreSplitCoordinator.maybeAct(
                        database, table, PARTITION_ID, DUMMY_CONTEXT, LoadKind.INSERT_FROM_FILES, false),
                SkipReason.DISABLED_BY_SESSION);
    }

    @Test
    public void testResolvedOptInBeatsAnOptedOutBoundSession() {
        ConnectContext.get().getSessionVariable().setEnableTabletPreSplit(false);

        Assertions.assertInstanceOf(PreSplitOutcome.Eligible.class, TabletPreSplitCoordinator.maybeAct(
                database, table, PARTITION_ID, DUMMY_CONTEXT, LoadKind.INSERT_FROM_FILES, true));
    }

    @Test
    public void testNotRangeDistributionSkipped() {
        when(table.isRangeDistribution()).thenReturn(false);

        assertSkipped(invokeMaybeAct(), SkipReason.NOT_RANGE_DISTRIBUTION);
    }

    @Test
    public void testNonNormalTableSkipped() {
        when(table.getState()).thenReturn(OlapTable.OlapTableState.SCHEMA_CHANGE);

        assertSkipped(invokeMaybeAct(), SkipReason.TABLE_NOT_NORMAL);
    }

    @Test
    public void maybeAct_baseAndEligibleRollup_eligible() {
        // A visible rollup with its own single tablet and scalar sort key no longer
        // disqualifies the table -- the getVisibleIndexMetas().size() != 1 gate is gone;
        // resolveVisibleIndexTargets checks every visible index independently instead.
        stubRollupIndex(/*tabletCount*/ 1, PresplitTestSupport.bigintColumn("k2"));

        Assertions.assertInstanceOf(PreSplitOutcome.Eligible.class, invokeMaybeAct());
    }

    @Test
    public void maybeAct_ineligibleRollup_skips() {
        // A rollup that fails per-index resolution (here: more than one tablet) must
        // still skip the whole target under HAS_MATERIALIZED_VIEW_OR_ROLLUP.
        stubRollupIndex(/*tabletCount*/ 2, PresplitTestSupport.bigintColumn("k2"));

        assertSkipped(invokeMaybeAct(), SkipReason.HAS_MATERIALIZED_VIEW_OR_ROLLUP);
    }

    @Test
    public void maybeAct_baseNonEmptyWithRollup_partitionNotEmpty() {
        // The base-index row-count check must still gate ahead of the per-index rollup
        // resolution, even when an otherwise-eligible rollup is present.
        when(baseIndex.getRowCount()).thenReturn(42L);
        stubRollupIndex(/*tabletCount*/ 1, PresplitTestSupport.bigintColumn("k2"));

        assertSkipped(invokeMaybeAct(), SkipReason.PARTITION_NOT_EMPTY);
    }

    @Test
    public void testUnsupportedSortKeyColumnTypeSkipped() {
        Column nonScalarKey = mock(Column.class);
        Type nonScalarType = mock(Type.class);
        when(nonScalarType.isScalarType()).thenReturn(false);
        when(nonScalarKey.getType()).thenReturn(nonScalarType);
        stubSortKeyColumns(nonScalarKey);

        assertSkipped(invokeMaybeAct(), SkipReason.UNSUPPORTED_SORT_KEY);
    }

    @Test
    public void testEmptyKeyColumnsSkipped() {
        stubSortKeyColumns();

        assertSkipped(invokeMaybeAct(), SkipReason.UNSUPPORTED_SORT_KEY);
    }

    @Test
    public void testUnsupportedTrailingSortKeyColumnTypeSkipped() {
        // Composite sort key where the leading column is scalar but a trailing
        // column is non-scalar. Eligibility must fail up front rather than let
        // the sampler reach SAMPLE_FAILED at decode time.
        Column scalarLead = mock(Column.class);
        when(scalarLead.getType()).thenReturn(IntegerType.BIGINT);
        Column nonScalarTrailing = mock(Column.class);
        Type nonScalarType = mock(Type.class);
        when(nonScalarType.isScalarType()).thenReturn(false);
        when(nonScalarTrailing.getType()).thenReturn(nonScalarType);
        stubSortKeyColumns(scalarLead, nonScalarTrailing);

        assertSkipped(invokeMaybeAct(), SkipReason.UNSUPPORTED_SORT_KEY);
    }

    @Test
    public void testMultipleBaseIndexTabletsSkipped() {
        when(baseIndex.getTablets()).thenReturn(List.of(mock(Tablet.class), mock(Tablet.class)));

        assertSkipped(invokeMaybeAct(), SkipReason.MULTIPLE_BASE_INDEX_TABLETS);
    }

    @Test
    public void testPartitionNotEmptySkipped() {
        when(baseIndex.getRowCount()).thenReturn(42L);

        assertSkipped(invokeMaybeAct(), SkipReason.PARTITION_NOT_EMPTY);
    }

    @Test
    public void testPartitionWithCommittedLoadButStaleRowCountSkipped() {
        // The row count still reads 0 until the next TabletStatMgr sweep, but the visible version
        // shows a load already committed rows to this partition.
        when(partition.getVisibleVersion()).thenReturn(PhysicalPartition.PARTITION_INIT_VERSION + 1);

        assertSkipped(invokeMaybeAct(), SkipReason.PARTITION_NOT_EMPTY);
    }

    @Test
    public void testMissingPartitionSkipped() {
        when(table.getPhysicalPartition(PARTITION_ID)).thenReturn(null);

        assertSkipped(invokeMaybeAct(), SkipReason.METADATA_NOT_RESOLVED);
    }

    @Test
    public void testMissingBaseIndexSkipped() {
        when(partition.getIndex(BASE_INDEX_META_ID)).thenReturn(null);

        assertSkipped(invokeMaybeAct(), SkipReason.METADATA_NOT_RESOLVED);
    }

    // ---- selectTabletCount (B2) ----

    private static int selectTabletCount(long totalBytes, int activeComputeNodeCount) {
        return TabletPreSplitCoordinator.selectTabletCount(
                new Estimates(totalBytes, /*totalRows*/ 0L), activeComputeNodeCount, Config.tablet_reshard_target_size);
    }

    @Test
    public void testTabletCountSmallLoadOnThreeComputeNodes() {
        // 1 GB load fills zero whole 2 GB min-split-size tablets, so the node count used for
        // alignment collapses to 1 instead of 3. Clamp lifts the result to the minimum 2 —
        // far better than 3 tablets of ~340 MB each.
        Assertions.assertEquals(2, selectTabletCount(DebugUtil.GIGABYTE, 3));
    }

    @Test
    public void testTabletCountLargeLoadOnThreeComputeNodes() {
        // 100 GB / 10 GB target = 10 tablets by bytes; rounded up to the next multiple
        // of the 3 compute nodes -> 12, so each node owns exactly 4 tablets.
        Assertions.assertEquals(12, selectTabletCount(100L * DebugUtil.GIGABYTE, 3));
    }

    @Test
    public void testTabletCountUsesCallerSuppliedTargetSizeSnapshot() {
        // Simulate the mutable global config changing after a caller captured its positive target.
        // The explicit snapshot must remain authoritative for this decision instead of re-reading 0.
        Config.tablet_reshard_target_size = 0L;
        Assertions.assertEquals(12, TabletPreSplitCoordinator.selectTabletCount(
                new Estimates(100L * DebugUtil.GIGABYTE, 0L), 3, 10L * DebugUtil.GIGABYTE));
    }

    @Test
    public void testTabletCountRoundsUpToComputeNodeMultiple() {
        // 70 GB / 10 GB target = 7 tablets by bytes; rounded up to the next multiple
        // of 3 -> 9 (avoids an uneven 3/2/2 spread across the nodes).
        Assertions.assertEquals(9, selectTabletCount(70L * DebugUtil.GIGABYTE, 3));
    }

    @Test
    public void testTabletCountAlreadyComputeNodeMultipleIsUnchanged() {
        // 60 GB / 10 GB target = 6 tablets by bytes, already a multiple of 3 -> 6.
        Assertions.assertEquals(6, selectTabletCount(60L * DebugUtil.GIGABYTE, 3));
    }

    @Test
    public void testTabletCountSmallLoadOnTwelveComputeNodes() {
        // A small load on a large cluster must NOT become one tiny tablet per node: 1 GB fills
        // zero whole 2 GB tablets, so alignment collapses to 1 and the result clamps to 2
        // (was 12 tablets of ~85 MB each before the min-split-size bound).
        Assertions.assertEquals(2, selectTabletCount(DebugUtil.GIGABYTE, 12));
    }

    @Test
    public void testTabletCountMinSplitSizeBoundsComputeNodeAlignment() {
        // 30 GB on 100 nodes: the byte target is 3 tablets and node alignment would otherwise
        // round/floor up to 100. The 2 GB min-split-size lets the input fill only 30 GB / 2 GB
        // = 15 tablets, so alignment is bounded to 15 nodes -> 15 tablets of 2 GB each.
        Assertions.assertEquals(15, selectTabletCount(30L * DebugUtil.GIGABYTE, 100));
    }

    @Test
    public void testTabletCountMinSplitSizeCapKeepsNodeMultiple() {
        // 5 GB on 10 nodes: fills only 5 GB / 2 GB = 2 whole min-split-size tablets, so
        // alignment collapses from 10 to 2 nodes -> 2 tablets of 2.5 GB rather than 10 of 512 MB.
        Assertions.assertEquals(2, selectTabletCount(5L * DebugUtil.GIGABYTE, 10));
    }

    @Test
    public void testTabletCountMinSplitSizeIsTunable() {
        // Raising the min-split-size to 5 GB tightens the bound: 30 GB / 5 GB = 6 whole tablets,
        // so alignment is bounded to 6 nodes -> 6 tablets even though 100 nodes are available.
        Config.tablet_reshard_min_split_size = 5L * DebugUtil.GIGABYTE;
        Assertions.assertEquals(6, selectTabletCount(30L * DebugUtil.GIGABYTE, 100));
    }

    @Test
    public void testTabletCountLargeLoadOnTwelveComputeNodes() {
        // 100 GB / 10 GB target = 10 tablets by bytes; compute-node floor of 12 wins.
        Assertions.assertEquals(12, selectTabletCount(100L * DebugUtil.GIGABYTE, 12));
    }

    @Test
    public void testTabletCountSaturatesAtMaxSplitCount() {
        // 10 PB / 10 GB target ≈ 1M tablets by bytes; clamps to tablet_reshard_max_split_count.
        Assertions.assertEquals(Config.tablet_reshard_max_split_count,
                selectTabletCount(10L * 1024L * DebugUtil.TERABYTE, 1));
    }

    @Test
    public void testTabletCountHugeEstimateSaturatesWithoutOverflow() {
        // Tiny target_size + near-Long.MAX_VALUE estimate: the node-count rounding
        // must not overflow (which would collapse the count to the node floor).
        // The estimate is clamped before alignment, so it saturates at max_split_count.
        Config.tablet_reshard_target_size = 1L;
        Assertions.assertEquals(Config.tablet_reshard_max_split_count,
                selectTabletCount(Long.MAX_VALUE, 3));
    }

    @Test
    public void testTabletCountFloorsAtTwo() {
        // Zero bytes + single compute node would give 1; clamp lifts it to the minimum 2.
        Assertions.assertEquals(2, selectTabletCount(0L, 1));
    }

    @Test
    public void testTabletCountRejectsNonPositiveComputeNodeCount() {
        Estimates anyEstimates = new Estimates(DebugUtil.GIGABYTE, 0L);
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> TabletPreSplitCoordinator.selectTabletCount(anyEstimates, 0,
                        Config.tablet_reshard_target_size));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> TabletPreSplitCoordinator.selectTabletCount(anyEstimates, -1,
                        Config.tablet_reshard_target_size));
    }

    @Test
    public void testTabletCountRejectsNonPositiveTargetSize() {
        Estimates anyEstimates = new Estimates(DebugUtil.GIGABYTE, 0L);
        Config.tablet_reshard_target_size = 0L;
        Assertions.assertThrows(IllegalStateException.class,
                () -> TabletPreSplitCoordinator.selectTabletCount(anyEstimates, 3,
                        Config.tablet_reshard_target_size));
        Config.tablet_reshard_target_size = -1L;
        Assertions.assertThrows(IllegalStateException.class,
                () -> TabletPreSplitCoordinator.selectTabletCount(anyEstimates, 3,
                        Config.tablet_reshard_target_size));
    }

    @Test
    public void testTabletCountRejectsMaxSplitCountBelowTwo() {
        Estimates anyEstimates = new Estimates(DebugUtil.GIGABYTE, 0L);
        Config.tablet_reshard_max_split_count = 1;
        Assertions.assertThrows(IllegalStateException.class,
                () -> TabletPreSplitCoordinator.selectTabletCount(anyEstimates, 3,
                        Config.tablet_reshard_target_size));
    }

    // ---- selectPreSplitTabletCount / tablet_pre_split_target_size ----

    private static int selectPreSplitTabletCount(long totalBytes, int activeComputeNodeCount) {
        return TabletPreSplitCoordinator.selectPreSplitTabletCount(
                new Estimates(totalBytes, /*totalRows*/ 0L), activeComputeNodeCount, tableWithoutOverride());
    }

    /** A table whose own target size is not in force (a hash or random table, or a range table without one). */
    private static OlapTable tableWithoutOverride() {
        OlapTable table = mock(OlapTable.class);
        when(table.getTabletReshardTargetSizeOverride(anyLong())).thenReturn(0L);
        return table;
    }

    /** A range table with a 1 GiB target size, which is in force only while the cluster target is positive. */
    private static OlapTable tableWithTargetSize() {
        OlapTable table = mock(OlapTable.class);
        when(table.getTabletReshardTargetSizeOverride(anyLong()))
                .thenAnswer(invocation -> (long) invocation.getArgument(0) > 0 ? DebugUtil.GIGABYTE : 0L);
        return table;
    }

    @Test
    public void preSplitFloorIsTwiceTheSmallerOfMinSplitAndTargetSize() {
        Config.tablet_pre_split_target_size = 0L;
        Assertions.assertEquals(4L * DebugUtil.GIGABYTE,
                TabletPreSplitCoordinator.preSplitFloorBytes(tableWithoutOverride()));

        Config.tablet_pre_split_target_size = 512L * DebugUtil.MEGABYTE;
        Assertions.assertEquals(DebugUtil.GIGABYTE,
                TabletPreSplitCoordinator.preSplitFloorBytes(tableWithoutOverride()));

        Assertions.assertEquals(2L * DebugUtil.GIGABYTE,
                TabletPreSplitCoordinator.preSplitFloorBytes(tableWithTargetSize()));
    }

    @Test
    public void preSplitFloorSaturates() {
        Config.tablet_reshard_min_split_size = Long.MAX_VALUE;
        Config.tablet_reshard_target_size = Long.MAX_VALUE;
        Config.tablet_pre_split_target_size = 0L;
        Assertions.assertEquals(Long.MAX_VALUE,
                TabletPreSplitCoordinator.preSplitFloorBytes(tableWithoutOverride()));
    }

    @Test
    public void aNonPositiveSizeTurnsTheFloorOff() {
        OlapTable plain = tableWithoutOverride();
        Config.tablet_pre_split_target_size = 0L;

        Config.tablet_reshard_min_split_size = 0L;
        assertFloorOff(plain);

        Config.tablet_reshard_min_split_size = -1L;
        assertFloorOff(plain);

        Config.tablet_reshard_min_split_size = 2L * DebugUtil.GIGABYTE;
        Config.tablet_reshard_target_size = 0L;
        assertFloorOff(plain);
    }

    private static void assertFloorOff(OlapTable table) {
        Assertions.assertEquals(0L, TabletPreSplitCoordinator.preSplitFloorBytes(table));
        Assertions.assertFalse(TabletPreSplitCoordinator.skipBelowPreSplitFloor(table, 1L, "test"));
    }

    @Test
    public void skipBelowPreSplitFloorIsStrictAndTreatsZeroAsUnknown() {
        Config.tablet_pre_split_target_size = 0L;
        OlapTable plain = tableWithoutOverride();
        long floor = TabletPreSplitCoordinator.preSplitFloorBytes(plain);
        boolean savedHasInit = MetricRepo.hasInit;
        MetricRepo.hasInit = true;
        PreSplitProfile profile = new PreSplitProfile();
        try (PreSplitProfile.Scope ignored = PreSplitProfile.startAttempt(profile, LoadKind.INSERT_FROM_FILES)) {
            long baseline = MetricRepo.COUNTER_TABLET_PRE_SPLIT_ELIGIBILITY_SKIPPED
                    .getMetric("input_too_small").getValue();

            Assertions.assertTrue(TabletPreSplitCoordinator.skipBelowPreSplitFloor(plain, floor - 1, "test"));
            Assertions.assertFalse(TabletPreSplitCoordinator.skipBelowPreSplitFloor(plain, floor, "test"));
            Assertions.assertFalse(TabletPreSplitCoordinator.skipBelowPreSplitFloor(plain, 0L, "test"));

            Assertions.assertEquals(baseline + 1L, MetricRepo.COUNTER_TABLET_PRE_SPLIT_ELIGIBILITY_SKIPPED
                    .getMetric("input_too_small").getValue().longValue());
            Assertions.assertEquals("SKIPPED: INPUT_TOO_SMALL", profile.toRuntimeProfile().getInfoString("Outcomes"));
        } finally {
            MetricRepo.hasInit = savedHasInit;
        }
    }

    @Test
    public void testPreSplitPrefersTableTarget() {
        OlapTable overriding = tableWithTargetSize();
        OlapTable plain = tableWithoutOverride();
        Config.tablet_pre_split_target_size = 512L * DebugUtil.MEGABYTE;
        Assertions.assertEquals(DebugUtil.GIGABYTE, TabletPreSplitCoordinator.preSplitTargetSize(overriding));
        Assertions.assertEquals(512L * DebugUtil.MEGABYTE, TabletPreSplitCoordinator.preSplitTargetSize(plain));

        // With the cluster target off the table target is not in force, so the pre-split config applies.
        Config.tablet_reshard_target_size = 0L;
        Assertions.assertEquals(512L * DebugUtil.MEGABYTE, TabletPreSplitCoordinator.preSplitTargetSize(overriding));
    }

    @Test
    public void testPreSplitTabletCountUsesTableTarget() {
        Config.tablet_pre_split_target_size = 0L;
        Config.tablet_reshard_target_size = 10L * DebugUtil.GIGABYTE;
        Estimates estimates = new Estimates(10L * DebugUtil.GIGABYTE, 0L);
        Assertions.assertEquals(12,
                TabletPreSplitCoordinator.selectPreSplitTabletCount(estimates, 3, tableWithTargetSize()));
        Assertions.assertEquals(3,
                TabletPreSplitCoordinator.selectPreSplitTabletCount(estimates, 3, tableWithoutOverride()));
    }

    private static int selectPreSplitTabletBudget(long totalBytes, int activeComputeNodeCount) {
        return TabletPreSplitCoordinator.selectPreSplitTabletBudget(
                new Estimates(totalBytes, /*totalRows*/ 0L), activeComputeNodeCount, tableWithoutOverride());
    }

    @Test
    public void testPreSplitTabletBudgetIsNotCappedByMaxSplitCount() {
        Config.tablet_pre_split_target_size = 0L;
        Config.tablet_reshard_max_split_count = 2;
        Assertions.assertEquals(12, selectPreSplitTabletBudget(100L * DebugUtil.GIGABYTE, 3));
        Assertions.assertEquals(2, selectPreSplitTabletCount(100L * DebugUtil.GIGABYTE, 3));
    }

    @Test
    public void testPreSplitTabletBudgetUsesTableTarget() {
        Config.tablet_pre_split_target_size = 0L;
        Config.tablet_reshard_target_size = 10L * DebugUtil.GIGABYTE;
        Estimates estimates = new Estimates(10L * DebugUtil.GIGABYTE, 0L);
        Assertions.assertEquals(12,
                TabletPreSplitCoordinator.selectPreSplitTabletBudget(estimates, 3, tableWithTargetSize()));
        Assertions.assertEquals(3,
                TabletPreSplitCoordinator.selectPreSplitTabletBudget(estimates, 3, tableWithoutOverride()));
    }

    @Test
    public void testPreSplitTabletBudgetMatchesTheCappedCountBelowTheCap() {
        Config.tablet_pre_split_target_size = 0L;
        assertBudgetMatchesCount(1, 3, 2);
        assertBudgetMatchesCount(70, 3, 9);
        assertBudgetMatchesCount(30, 100, 15);
        Assertions.assertEquals(2, selectPreSplitTabletCount(0L, 1));
        Assertions.assertEquals(2, selectPreSplitTabletBudget(0L, 1));
    }

    private static void assertBudgetMatchesCount(long gib, int activeComputeNodeCount, int expected) {
        long bytes = gib * DebugUtil.GIGABYTE;
        Assertions.assertEquals(expected, selectPreSplitTabletCount(bytes, activeComputeNodeCount));
        Assertions.assertEquals(expected, selectPreSplitTabletBudget(bytes, activeComputeNodeCount));
    }

    @Test
    public void testPreSplitTabletBudgetSaturatesWithoutOverflow() {
        Config.tablet_pre_split_target_size = 1L;
        Assertions.assertEquals(Integer.MAX_VALUE, selectPreSplitTabletBudget(Long.MAX_VALUE, 3));
    }

    @Test
    public void testPreSplitTargetSizeDefaultsToReshardTargetSize() {
        // Zero is the default: pre-split must size exactly as it did before the config existed.
        Config.tablet_pre_split_target_size = 0L;
        Assertions.assertEquals(Config.tablet_reshard_target_size,
                TabletPreSplitCoordinator.preSplitTargetSize(tableWithoutOverride()));
        Assertions.assertEquals(selectTabletCount(100L * DebugUtil.GIGABYTE, 3),
                selectPreSplitTabletCount(100L * DebugUtil.GIGABYTE, 3));
    }

    @Test
    public void testPreSplitTargetSizeOverridesReshardTargetSize() {
        Config.tablet_pre_split_target_size = DebugUtil.GIGABYTE;
        Assertions.assertEquals(DebugUtil.GIGABYTE, TabletPreSplitCoordinator.preSplitTargetSize(tableWithoutOverride()));
    }

    @Test
    public void testPreSplitTargetSizeNegativeFallsBackToReshardTargetSize() {
        // Guards the > 0 test: a negative value must not reach the sizing precondition as a
        // "configured" override, because that would fail the load's pre-split with an
        // IllegalStateException instead of falling back.
        Config.tablet_pre_split_target_size = -1L;
        Assertions.assertEquals(Config.tablet_reshard_target_size,
                TabletPreSplitCoordinator.preSplitTargetSize(tableWithoutOverride()));
        Assertions.assertEquals(12, selectPreSplitTabletCount(100L * DebugUtil.GIGABYTE, 3));
    }

    @Test
    public void testPreSplitTargetSizeUnblocksSinkParallelismForSmallPartitions() {
        // A ~4 GB range partition on a 30-node warehouse. Under the 10 GB reshard target the
        // byte volume asks for one tablet and the 2 GB min-split-size bound caps node alignment
        // at two, so the clamp floor produces the minimum 2 tablets -- barely more sink
        // parallelism than the single catch-all tablet the partition started from.
        Assertions.assertEquals(2, selectPreSplitTabletCount(4L * DebugUtil.GIGABYTE, 30));

        // Lowering only the pre-split target to 512 MB carves the same partition into 8 tablets,
        // so the load's sink spreads over 8 backends instead of 1. tablet_reshard_target_size is
        // untouched: the two-argument form still answers 2, and the background split/merge daemon
        // still measures against 10 GB, so it merges these back together after the load.
        Config.tablet_pre_split_target_size = 512L * DebugUtil.MEGABYTE;
        Assertions.assertEquals(8, selectPreSplitTabletCount(4L * DebugUtil.GIGABYTE, 30));
        Assertions.assertEquals(2, selectTabletCount(4L * DebugUtil.GIGABYTE, 30));
    }

    @Test
    public void testPreSplitTargetSizeAloneOvercomesMinSplitSize() {
        // effectiveMinSize is min(tablet_reshard_min_split_size, targetSize), so lowering the
        // pre-split target alone is sufficient and no second knob is needed: the 2 GB
        // min-split-size does not veto the finer split. Were it not clamped, 1900 MB would fill
        // zero whole 2 GB tablets, node alignment would collapse to 1, and this would answer 4
        // instead of aligning to 3 nodes for 6.
        Config.tablet_pre_split_target_size = 512L * DebugUtil.MEGABYTE;
        Config.tablet_reshard_min_split_size = 2L * DebugUtil.GIGABYTE;
        Assertions.assertEquals(6, selectPreSplitTabletCount(1900L * DebugUtil.MEGABYTE, 30));
        Assertions.assertEquals(2, selectTabletCount(1900L * DebugUtil.MEGABYTE, 30));
    }

    // ---- runPreSplit pipeline orchestration ----

    private static final PreSplitPipeline.PreparedReshardJob FAKE_PREPARED_JOB =
            new PreSplitPipeline.PreparedReshardJob(new Object());

    private static class FakePipeline implements PreSplitPipeline {
        Optional<PreparedReshardJob> preSubmitReturn = Optional.of(FAKE_PREPARED_JOB);
        StarRocksException preSubmitThrow;
        StarRocksException submitThrow;
        StarRocksException awaitThrow;
        int preSubmitCalls;
        int submitCalls;
        int awaitCalls;

        @Override
        public Optional<PreparedReshardJob> preSubmit(SampleRequest request, int activeComputeNodeCount,
                                                       Duration timeout) throws StarRocksException {
            preSubmitCalls++;
            if (preSubmitThrow != null) {
                throw preSubmitThrow;
            }
            return preSubmitReturn;
        }

        @Override
        public void submit(PreparedReshardJob preparedJob) throws StarRocksException {
            submitCalls++;
            if (submitThrow != null) {
                throw submitThrow;
            }
        }

        @Override
        public void awaitFinished(PreparedReshardJob preparedJob, Duration timeout,
                                  java.util.function.BooleanSupplier shouldAbort) throws StarRocksException {
            awaitCalls++;
            if (awaitThrow != null) {
                throw awaitThrow;
            }
        }
    }

    private PreSplitOutcome invokeRunPreSplit(FakePipeline pipeline) throws PreSplitPostSubmitTimeoutException {
        return invokeRunPreSplit(pipeline, LoadKind.INSERT_FROM_FILES);
    }

    private PreSplitOutcome invokeRunPreSplit(FakePipeline pipeline, LoadKind loadKind)
            throws PreSplitPostSubmitTimeoutException {
        return TabletPreSplitCoordinator.runPreSplit(
                database, table, PARTITION_ID, DUMMY_CONTEXT,
                loadKind, pipeline, /*activeComputeNodeCount*/ 3);
    }

    @Test
    public void testRunPreSplitSkipsWhenEligibilityFails() throws Exception {
        // Eligibility fails → pipeline must not be invoked.
        when(table.isRangeDistribution()).thenReturn(false);
        FakePipeline pipeline = new FakePipeline();

        PreSplitOutcome outcome = invokeRunPreSplit(pipeline);

        assertSkipped(outcome, SkipReason.NOT_RANGE_DISTRIBUTION);
        Assertions.assertEquals(0, pipeline.preSubmitCalls, "pipeline.preSubmit should not run when eligibility fails");
    }

    @Test
    public void testRunPreSplitHappyPathReturnsFinished() throws Exception {
        FakePipeline pipeline = new FakePipeline();

        PreSplitOutcome outcome = invokeRunPreSplit(pipeline);

        Assertions.assertInstanceOf(PreSplitOutcome.Finished.class, outcome);
        Assertions.assertEquals(1, pipeline.preSubmitCalls);
        Assertions.assertEquals(1, pipeline.submitCalls);
        Assertions.assertEquals(1, pipeline.awaitCalls);
    }

    @Test
    public void testRunPreSplitPreSubmitTimeoutMapsToSkipped() throws Exception {
        FakePipeline pipeline = new FakePipeline();
        pipeline.preSubmitThrow = new PreSplitPreSubmitTimeoutException("sampler exceeded budget");

        PreSplitOutcome outcome = invokeRunPreSplit(pipeline);

        assertSkipped(outcome, SkipReason.TIMEOUT_PRE_SUBMIT);
        Assertions.assertEquals(0, pipeline.submitCalls);
        Assertions.assertEquals(0, pipeline.awaitCalls);
    }

    @Test
    public void testRunPreSplitSampleFailureMapsToSkipped() throws Exception {
        FakePipeline pipeline = new FakePipeline();
        pipeline.preSubmitThrow = new StarRocksException("connector unavailable");

        PreSplitOutcome outcome = invokeRunPreSplit(pipeline);

        assertSkipped(outcome, SkipReason.SAMPLE_FAILED);
        Assertions.assertEquals(0, pipeline.submitCalls);
    }

    @Test
    public void testRunPreSplitNoUsefulCutsSkipsBeforeSubmit() throws Exception {
        FakePipeline pipeline = new FakePipeline();
        pipeline.preSubmitReturn = Optional.empty();

        PreSplitOutcome outcome = invokeRunPreSplit(pipeline);

        assertSkipped(outcome, SkipReason.NO_USEFUL_CUTS);
        Assertions.assertEquals(0, pipeline.submitCalls);
        Assertions.assertEquals(0, pipeline.awaitCalls);
    }

    @Test
    public void testRunPreSplitSubmitFailureMapsToSkipped() throws Exception {
        FakePipeline pipeline = new FakePipeline();
        pipeline.submitThrow = new StarRocksException("table state changed during submit");

        PreSplitOutcome outcome = invokeRunPreSplit(pipeline);

        assertSkipped(outcome, SkipReason.SUBMIT_FAILED);
        Assertions.assertEquals(0, pipeline.awaitCalls);
    }

    @Test
    public void testRunPreSplitPostSubmitTimeoutPropagates() {
        FakePipeline pipeline = new FakePipeline();
        pipeline.awaitThrow = new PreSplitPostSubmitTimeoutException("job did not finish in 300s");

        // Caller (load executor) is expected to catch this and abort the load txn.
        Assertions.assertThrows(PreSplitPostSubmitTimeoutException.class,
                () -> invokeRunPreSplit(pipeline));
    }

    @Test
    public void testRunPreSplitPostSubmitTimeoutRecordsHardCapMetric() {
        withCoordinatorMetricsWired(counter -> {
            FakePipeline pipeline = new FakePipeline();
            pipeline.awaitThrow = new PreSplitPostSubmitTimeoutException("job did not finish in 300s");

            Assertions.assertThrows(PreSplitPostSubmitTimeoutException.class,
                    () -> invokeRunPreSplit(pipeline));
            Assertions.assertEquals(1L, counter.getValue().longValue(),
                    "post-submit timeout should record one hard-cap event");
        });
    }

    /**
     * Wire every coordinator-side pre-split metric and execute {@code body}. The hard-cap counter
     * is passed to {@code body} for the common-case assertion; the sibling load-abort counter and
     * the two wait-time histograms are also stood up so that
     * {@link MetricRepo#hasInit} = true does not NPE when the coordinator touches them. Previous
     * state is restored in a finally block so other tests stay isolated.
     */
    private static void withCoordinatorMetricsWired(java.util.function.Consumer<LongCounterMetric> body) {
        LongCounterMetric hardCap = new LongCounterMetric(
                "tablet_pre_split_post_submit_hard_cap", MetricUnit.REQUESTS, "hard-cap events");
        LongCounterMetric loadAbort = new LongCounterMetric(
                "tablet_pre_split_load_abort", MetricUnit.REQUESTS, "load aborts");
        MetricRegistry localRegistry = new MetricRegistry();

        LongCounterMetric savedHardCap = MetricRepo.COUNTER_TABLET_PRE_SPLIT_POST_SUBMIT_HARD_CAP;
        LongCounterMetric savedLoadAbort = MetricRepo.COUNTER_TABLET_PRE_SPLIT_LOAD_ABORT;
        Histogram savedPreSubmitHistogram = MetricRepo.HISTO_TABLET_PRE_SPLIT_PRE_SUBMIT_WAIT_MS;
        Histogram savedPostSubmitHistogram = MetricRepo.HISTO_TABLET_PRE_SPLIT_POST_SUBMIT_WAIT_MS;
        boolean savedHasInit = MetricRepo.hasInit;

        MetricRepo.COUNTER_TABLET_PRE_SPLIT_POST_SUBMIT_HARD_CAP = hardCap;
        MetricRepo.COUNTER_TABLET_PRE_SPLIT_LOAD_ABORT = loadAbort;
        MetricRepo.HISTO_TABLET_PRE_SPLIT_PRE_SUBMIT_WAIT_MS = localRegistry.histogram("pre_submit_wait_ms");
        MetricRepo.HISTO_TABLET_PRE_SPLIT_POST_SUBMIT_WAIT_MS = localRegistry.histogram("post_submit_wait_ms");
        MetricRepo.hasInit = true;
        try {
            body.accept(hardCap);
        } finally {
            MetricRepo.hasInit = savedHasInit;
            MetricRepo.COUNTER_TABLET_PRE_SPLIT_POST_SUBMIT_HARD_CAP = savedHardCap;
            MetricRepo.COUNTER_TABLET_PRE_SPLIT_LOAD_ABORT = savedLoadAbort;
            MetricRepo.HISTO_TABLET_PRE_SPLIT_PRE_SUBMIT_WAIT_MS = savedPreSubmitHistogram;
            MetricRepo.HISTO_TABLET_PRE_SPLIT_POST_SUBMIT_WAIT_MS = savedPostSubmitHistogram;
        }
    }

    @Test
    public void testRunPreSplitSubmitFailureDoesNotRecordHardCapMetric() {
        withCoordinatorMetricsWired(counter -> {
            FakePipeline pipeline = new FakePipeline();
            pipeline.submitThrow = new StarRocksException("submit rejected");

            Assertions.assertDoesNotThrow(() -> invokeRunPreSplit(pipeline));
            Assertions.assertEquals(0L, counter.getValue().longValue(),
                    "submit failure must not touch the hard-cap counter");
        });
    }

    @Test
    public void testRunPreSplitJobFailureBeforeFinishDoesNotRecordHardCapMetric() {
        withCoordinatorMetricsWired(counter -> {
            FakePipeline pipeline = new FakePipeline();
            pipeline.awaitThrow = new StarRocksException("job CANCELLED");

            Assertions.assertDoesNotThrow(() -> invokeRunPreSplit(pipeline));
            Assertions.assertEquals(0L, counter.getValue().longValue(),
                    "non-timeout terminal-state failure must not touch the hard-cap counter");
        });
    }

    @Test
    public void testRunPreSplitJobFailureBeforeFinishMapsToSkipped() throws Exception {
        // The admitted job entered a terminal-error state (e.g. CANCELLED) before reaching FINISHED.
        FakePipeline pipeline = new FakePipeline();
        pipeline.awaitThrow = new StarRocksException("job CANCELLED");

        PreSplitOutcome outcome = invokeRunPreSplit(pipeline);

        assertSkipped(outcome, SkipReason.JOB_FAILED_BEFORE_FINISH);
    }

    @Test
    public void testRunPreSplitRejectsNullPipeline() {
        Assertions.assertThrows(NullPointerException.class, () -> TabletPreSplitCoordinator.runPreSplit(
                database, table, PARTITION_ID, DUMMY_CONTEXT, LoadKind.INSERT_FROM_FILES, null, 3));
    }

    @Test
    public void testRunPreSplitRejectsNonPositiveComputeNodeCount() {
        FakePipeline pipeline = new FakePipeline();
        Assertions.assertThrows(IllegalArgumentException.class, () -> TabletPreSplitCoordinator.runPreSplit(
                database, table, PARTITION_ID, DUMMY_CONTEXT, LoadKind.INSERT_FROM_FILES, pipeline, 0));
    }

    @Test
    public void testEligibilitySkipRecordsLabelledMetric() {
        // MetricWithLabelGroup lazily creates a per-label counter on first .getMetric() call and
        // caches it, so we can read the baseline + the post-skip value without touching the final
        // static field at all. Other tests may have already populated other label buckets — that
        // is fine because we read only the NOT_RANGE_DISTRIBUTION bucket.
        boolean savedHasInit = MetricRepo.hasInit;
        MetricRepo.hasInit = true;
        try {
            String label = SkipReason.NOT_RANGE_DISTRIBUTION.name().toLowerCase();
            long baseline = MetricRepo.COUNTER_TABLET_PRE_SPLIT_ELIGIBILITY_SKIPPED
                    .getMetric(label).getValue();

            when(table.isRangeDistribution()).thenReturn(false);
            assertSkipped(invokeMaybeAct(), SkipReason.NOT_RANGE_DISTRIBUTION);

            Assertions.assertEquals(baseline + 1L,
                    MetricRepo.COUNTER_TABLET_PRE_SPLIT_ELIGIBILITY_SKIPPED.getMetric(label).getValue().longValue(),
                    "eligibility skip should bump the reason-specific bucket");
        } finally {
            MetricRepo.hasInit = savedHasInit;
        }
    }

    @Test
    public void testSamplerFailedCounterIncrementsForPostEligibilitySkips() {
        // Three post-eligibility failure modes (sampler attempted, never produced
        // an admitted reshard job) each bump tablet_pre_split_sampler_failed
        // under their lower-cased SkipReason label. Distinct from
        // tablet_pre_split_eligibility_skipped (sampler never ran).
        // withCoordinatorMetricsWired stands up the histograms the coordinator
        // touches in its finally block so this doesn't NPE without
        // MetricRepo.init().
        withCoordinatorMetricsWired(ignoredHardCapCounter -> {
            assertSamplerFailedBucketIncrementsBy1(SkipReason.SAMPLE_FAILED, pipeline ->
                    pipeline.preSubmitThrow = new StarRocksException("connector unavailable"));
            assertSamplerFailedBucketIncrementsBy1(SkipReason.TIMEOUT_PRE_SUBMIT, pipeline ->
                    pipeline.preSubmitThrow = new PreSplitPreSubmitTimeoutException("sampler exceeded budget"));
            assertSamplerFailedBucketIncrementsBy1(SkipReason.SUBMIT_FAILED, pipeline ->
                    pipeline.submitThrow = new StarRocksException("table state changed during submit"));
        });
    }

    @Test
    public void testDerivedRouteRecordsAdmissionRejectionInTheEligibilityFamily() {
        // A derived route runs no sampler, so an admission rejection must not bump
        // tablet_pre_split_sampler_failed: that counter is read as a ratio against the
        // sampler-invocation counter, and a failure with no matching invocation breaks it.
        Config.enable_tablet_pre_split_for_mv_refresh = true;
        withCoordinatorMetricsWired(ignoredHardCapCounter -> {
            String label = SkipReason.SUBMIT_FAILED.name().toLowerCase();
            long eligibilityBaseline = MetricRepo.COUNTER_TABLET_PRE_SPLIT_ELIGIBILITY_SKIPPED
                    .getMetric(label).getValue();
            long samplerFailedBaseline = MetricRepo.COUNTER_TABLET_PRE_SPLIT_SAMPLER_FAILED
                    .getMetric(label).getValue();

            FakePipeline pipeline = new FakePipeline();
            pipeline.submitThrow = new StarRocksException("table state changed during submit");
            PreSplitOutcome outcome;
            try {
                outcome = invokeRunPreSplit(pipeline, LoadKind.MV_REFRESH);
            } catch (PreSplitPostSubmitTimeoutException impossible) {
                throw new AssertionError("post-submit timeout cannot fire on a submit failure", impossible);
            }

            assertSkipped(outcome, SkipReason.SUBMIT_FAILED);
            Assertions.assertEquals(eligibilityBaseline + 1L,
                    MetricRepo.COUNTER_TABLET_PRE_SPLIT_ELIGIBILITY_SKIPPED.getMetric(label).getValue().longValue(),
                    "derived admission rejection belongs to the eligibility family");
            Assertions.assertEquals(samplerFailedBaseline,
                    MetricRepo.COUNTER_TABLET_PRE_SPLIT_SAMPLER_FAILED.getMetric(label).getValue().longValue(),
                    "derived admission rejection must not bump the sampler-failed family");
        });
    }

    @Test
    public void testUnsupportedSourceIsRecordedInTheEligibilityFamily() {
        withCoordinatorMetricsWired(ignoredHardCapCounter -> {
            String label = SkipReason.UNSUPPORTED_LOAD_SOURCE.name().toLowerCase();
            long eligibilityBaseline = MetricRepo.COUNTER_TABLET_PRE_SPLIT_ELIGIBILITY_SKIPPED
                    .getMetric(label).getValue();
            String failedLabel = SkipReason.SAMPLE_FAILED.name().toLowerCase();
            long sampleFailedBaseline = MetricRepo.COUNTER_TABLET_PRE_SPLIT_SAMPLER_FAILED
                    .getMetric(failedLabel).getValue();

            FakePipeline pipeline = new FakePipeline();
            pipeline.preSubmitThrow =
                    new PreSplitSourceUnsupportedException(SkipReason.UNSUPPORTED_LOAD_SOURCE, "broker-backed");
            PreSplitOutcome outcome;
            try {
                outcome = invokeRunPreSplit(pipeline);
            } catch (PreSplitPostSubmitTimeoutException impossible) {
                throw new AssertionError("post-submit timeout cannot fire before submit", impossible);
            }

            assertSkipped(outcome, SkipReason.UNSUPPORTED_LOAD_SOURCE);
            Assertions.assertEquals(eligibilityBaseline + 1L,
                    MetricRepo.COUNTER_TABLET_PRE_SPLIT_ELIGIBILITY_SKIPPED.getMetric(label).getValue().longValue(),
                    "an unsupported source belongs to the eligibility family");
            Assertions.assertEquals(sampleFailedBaseline,
                    MetricRepo.COUNTER_TABLET_PRE_SPLIT_SAMPLER_FAILED.getMetric(failedLabel).getValue().longValue(),
                    "an unsupported source is not a sampler failure");
            Assertions.assertEquals(0, pipeline.submitCalls);
        });
    }

    @Test
    public void testDerivedRouteSurvivesNonPositiveSampleByteLimit() throws Exception {
        // tablet_pre_split_sample_byte_limit is mutable and SampleRequest rejects a non-positive
        // value, so a derived route that read it would throw IllegalArgumentException before the
        // pipeline ran -- escaping the coordinator with no skip reason recorded at all.
        Config.enable_tablet_pre_split_for_mv_refresh = true;
        Config.tablet_pre_split_sample_byte_limit = 0L;

        FakePipeline pipeline = new FakePipeline();
        PreSplitOutcome outcome = invokeRunPreSplit(pipeline, LoadKind.MV_REFRESH);

        Assertions.assertInstanceOf(PreSplitOutcome.Finished.class, outcome);
        Assertions.assertEquals(1, pipeline.preSubmitCalls, "the derived pipeline must still be reached");
    }

    @Test
    public void testSampledRouteStillReadsTheSampleByteLimit() {
        // The inverse, so the derived placeholder cannot silently start applying to sampled routes:
        // a sampled route must keep consulting the config, invalid value and all.
        Config.tablet_pre_split_sample_byte_limit = 0L;

        Assertions.assertThrows(IllegalArgumentException.class,
                () -> invokeRunPreSplit(new FakePipeline(), LoadKind.INSERT_FROM_FILES));
    }

    private void assertSamplerFailedBucketIncrementsBy1(
            SkipReason reason, Consumer<FakePipeline> pipelineConfigurer) {
        String label = reason.name().toLowerCase();
        long baseline = MetricRepo.COUNTER_TABLET_PRE_SPLIT_SAMPLER_FAILED
                .getMetric(label).getValue();

        FakePipeline pipeline = new FakePipeline();
        pipelineConfigurer.accept(pipeline);
        // Caller drives only pre-submit / submit failure modes, so runPreSplit
        // never reaches awaitFinished where PreSplitPostSubmitTimeoutException
        // could fire. Wrap so a Consumer lambda body type-checks.
        PreSplitOutcome outcome;
        try {
            outcome = invokeRunPreSplit(pipeline);
        } catch (PreSplitPostSubmitTimeoutException impossible) {
            throw new AssertionError("post-submit timeout cannot fire on a pre-submit failure path", impossible);
        }
        assertSkipped(outcome, reason);

        Assertions.assertEquals(baseline + 1L,
                MetricRepo.COUNTER_TABLET_PRE_SPLIT_SAMPLER_FAILED.getMetric(label).getValue().longValue(),
                "sampler-failed counter should bump the " + label + " bucket");
    }

    @Test
    public void testRunPreSplitPostSubmitTimeoutBumpsLoadAbortCounter() {
        // hard-cap and load-abort are sibling counters incremented on the same post-submit
        // timeout path; withCoordinatorMetricsWired stands both up.
        withCoordinatorMetricsWired(hardCap -> {
            FakePipeline pipeline = new FakePipeline();
            pipeline.awaitThrow = new PreSplitPostSubmitTimeoutException("job did not finish in 300s");

            Assertions.assertThrows(PreSplitPostSubmitTimeoutException.class,
                    () -> invokeRunPreSplit(pipeline));
            Assertions.assertEquals(1L, hardCap.getValue().longValue());
            Assertions.assertEquals(1L,
                    MetricRepo.COUNTER_TABLET_PRE_SPLIT_LOAD_ABORT.getValue().longValue(),
                    "post-submit timeout should also bump the load-abort counter");
        });
    }

    @Test
    public void testRunPreSplitBareTimeoutExceptionMapsToHardCap() {
        // Defense in depth: even if the pipeline throws a generic TimeoutException (the
        // parent class) rather than the typed PreSplitPostSubmitTimeoutException, the
        // coordinator must treat it as a post-submit hard-cap event and propagate (load
        // txn aborts). Otherwise the bare timeout would fall into the StarRocksException
        // catch and the load would proceed against unfinished tablet metadata.
        withCoordinatorMetricsWired(counter -> {
            FakePipeline pipeline = new FakePipeline();
            pipeline.awaitThrow = new TimeoutException("bare timeout from deeper await");

            PreSplitPostSubmitTimeoutException thrown = Assertions.assertThrows(
                    PreSplitPostSubmitTimeoutException.class, () -> invokeRunPreSplit(pipeline));
            Assertions.assertSame(pipeline.awaitThrow, thrown.getCause(),
                    "the original timeout should be the wrapped exception's cause");
            Assertions.assertEquals(1L, counter.getValue().longValue(),
                    "bare TimeoutException must record one hard-cap event");
        });
    }
}
