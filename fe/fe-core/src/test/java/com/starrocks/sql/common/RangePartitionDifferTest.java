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

package com.starrocks.sql.common;

import com.google.common.collect.Maps;
import com.google.common.collect.Range;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.TableProperty;
import com.starrocks.catalog.mv.MVTimelinessArbiter;
import com.starrocks.common.AnalysisException;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.PartitionValue;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MVTestBase;
import com.starrocks.type.DateType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.Map;
import java.util.Set;

/**
 * Tests for {@link RangePartitionDiffer}.
 *
 * <p>A refresh with PARTITION START/END must not partially replace a partition set: when a shape
 * change swaps one or more old MV partitions for one or more mapped partitions (fine to coarse, or
 * coarse to fine), the replacement component is applied only if it is fully inside the requested
 * range, otherwise it is left completely untouched.
 */
public class RangePartitionDifferTest extends MVTestBase {

    private static final Column PARTITION_COLUMN = new Column("k1", DateType.DATETIME);

    @BeforeAll
    public static void beforeClass() throws Exception {
        MVTestBase.beforeClass();
        starRocksAssert.withTable("CREATE TABLE range_differ_base (k1 date, v1 int)\n" +
                "PARTITION BY RANGE(k1) (\n" +
                "    PARTITION p1 VALUES LESS THAN ('2020-02-01'),\n" +
                "    PARTITION p2 VALUES LESS THAN ('2020-03-01')\n" +
                ")\n" +
                "DISTRIBUTED BY HASH(v1) BUCKETS 1\n" +
                "PROPERTIES('replication_num' = '1');");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW range_differ_mv\n" +
                "PARTITION BY k1 DISTRIBUTED BY HASH(k1) BUCKETS 1 REFRESH DEFERRED MANUAL\n" +
                "AS SELECT k1, sum(v1) AS v1 FROM range_differ_base GROUP BY k1");
    }

    private static Range<PartitionKey> range(String lower, String upper) throws AnalysisException {
        PartitionKey lo = PartitionKey.createPartitionKey(Collections.singletonList(new PartitionValue(lower)),
                Collections.singletonList(PARTITION_COLUMN));
        PartitionKey hi = PartitionKey.createPartitionKey(Collections.singletonList(new PartitionValue(upper)),
                Collections.singletonList(PARTITION_COLUMN));
        return Range.closedOpen(lo, hi);
    }

    private static PCellSortedSet cells(Map<String, Range<PartitionKey>> ranges) {
        PCellSortedSet result = PCellSortedSet.of();
        for (Map.Entry<String, Range<PartitionKey>> entry : ranges.entrySet()) {
            result.add(entry.getKey(), PRangeCell.of(entry.getValue()));
        }
        return result;
    }

    private static RangePartitionDiffer differ(Range<PartitionKey> rangeToInclude) {
        return differ(rangeToInclude, 0);
    }

    private static RangePartitionDiffer differ(Range<PartitionKey> rangeToInclude, int autoRefreshPartitionsLimit) {
        MaterializedView mv = Mockito.mock(MaterializedView.class);
        Mockito.when(mv.getName()).thenReturn("test_mv");
        Mockito.when(mv.getPartitionInfo()).thenReturn(Mockito.mock(PartitionInfo.class));
        TableProperty tableProperty = Mockito.mock(TableProperty.class);
        Mockito.when(tableProperty.getAutoRefreshPartitionsLimit()).thenReturn(autoRefreshPartitionsLimit);
        Mockito.when(mv.getTableProperty()).thenReturn(tableProperty);
        return new RangePartitionDiffer(mv, MVTimelinessArbiter.QueryRewriteParams.ofRefresh(), rangeToInclude);
    }

    private static PCellSortedSet fineToCoarseSrc() throws AnalysisException {
        return cells(Map.of(
                "p20210501_20210601", range("2021-05-01", "2021-06-01"),
                "p20210601_20210701", range("2021-06-01", "2021-07-01")));
    }

    private static PCellSortedSet fineToCoarseDst() throws AnalysisException {
        return cells(Map.of(
                "p20210501_20210502", range("2021-05-01", "2021-05-02"),
                "p20210502_20210503", range("2021-05-02", "2021-05-03"),
                "p20210601_20210602", range("2021-06-01", "2021-06-02"),
                "p20210602_20210603", range("2021-06-02", "2021-06-03")));
    }

    @Test
    public void testPartitionDiffOfInactivatedMvNamesTheMv() {
        MaterializedView mv = getMv("range_differ_mv");
        RangePartitionDiffer differ =
                new RangePartitionDiffer(mv, MVTimelinessArbiter.QueryRewriteParams.ofRefresh(), null);
        mv.setInactiveAndReason("inactivated by the test");
        try {
            IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> differ.computePartitionDiff(null, Maps.newHashMap()));
            Assertions.assertTrue(e.getMessage().contains("materialized view range_differ_mv"), e.getMessage());
            Assertions.assertTrue(e.getMessage().contains("inactive reason: inactivated by the test"),
                    e.getMessage());
        } finally {
            mv.setActive();
        }
    }

    /**
     * Fine -&gt; coarse migration with a bounded refresh that only covers June: the out-of-range May
     * history must not be dropped even though its coarse replacement (May month) is pruned.
     */
    @Test
    public void testFineToCoarseKeepsOutOfRangeHistory() throws Exception {
        RangePartitionDiffer differ = differ(range("2021-06-01", "2021-07-01"));
        PartitionDiff diff = differ.diff(fineToCoarseSrc(), fineToCoarseDst(), true);

        Assertions.assertEquals(Collections.singleton("p20210601_20210701"), diff.getAdds().getPartitionNames());
        // in-range June days are still migrated
        Assertions.assertTrue(diff.getDeletes().containsName("p20210601_20210602"));
        Assertions.assertTrue(diff.getDeletes().containsName("p20210602_20210603"));
        // out-of-range May days must be preserved
        Assertions.assertFalse(diff.getDeletes().containsName("p20210501_20210502"));
        Assertions.assertFalse(diff.getDeletes().containsName("p20210502_20210503"));
    }

    /**
     * A genuine deletion and a pure addition that only touch at an endpoint must NOT be fused into one
     * replacement component; the old partition must still be deleted even when the refresh range only
     * covers the new partition.
     */
    @Test
    public void testAdjacentDeletionAndAdditionAreSeparate() throws Exception {
        PCellSortedSet src = cells(Map.of("p20210502_20210503", range("2021-05-02", "2021-05-03")));
        PCellSortedSet dst = cells(Map.of("p20210501_20210502", range("2021-05-01", "2021-05-02")));

        RangePartitionDiffer differ = differ(range("2021-05-02", "2021-05-03"));
        differ.setRejectPartialShapeOverlap(true);
        PartitionDiff diff = differ.diff(src, dst, true);

        Assertions.assertEquals(Collections.singleton("p20210502_20210503"), diff.getAdds().getPartitionNames());
        Assertions.assertEquals(Collections.singleton("p20210501_20210502"), diff.getDeletes().getPartitionNames());
    }

    /** Aligned range fully covering the replacement component migrates it as usual. */
    @Test
    public void testAlignedRangeMigratesFully() throws Exception {
        PCellSortedSet src = cells(Map.of("p20210501_20210601", range("2021-05-01", "2021-06-01")));
        PCellSortedSet dst = cells(Map.of(
                "p20210501_20210502", range("2021-05-01", "2021-05-02"),
                "p20210502_20210503", range("2021-05-02", "2021-05-03")));

        RangePartitionDiffer differ = differ(range("2021-05-01", "2021-06-01"));
        differ.setRejectPartialShapeOverlap(true);
        PartitionDiff diff = differ.diff(src, dst, true);

        Assertions.assertEquals(Collections.singleton("p20210501_20210601"), diff.getAdds().getPartitionNames());
        Assertions.assertEquals(2, diff.getDeletes().size());
        Assertions.assertTrue(diff.getDeletes().containsName("p20210501_20210502"));
        Assertions.assertTrue(diff.getDeletes().containsName("p20210502_20210503"));
        Assertions.assertEquals(Collections.singleton("p20210501_20210601"),
                diff.getReplacementAdds().getPartitionNames());
    }

    /**
     * An auto-generated continuation batch (rejectPartialShapeOverlap=false) that partially overlaps a
     * replacement component silently leaves the component untouched.
     */
    @Test
    public void testSubRangeLeavesComponentUntouchedWhenNotRejecting() throws Exception {
        PCellSortedSet src = cells(Map.of("p20210501_20210601", range("2021-05-01", "2021-06-01")));
        PCellSortedSet dst = cells(Map.of(
                "p20210501_20210502", range("2021-05-01", "2021-05-02"),
                "p20210502_20210503", range("2021-05-02", "2021-05-03")));

        RangePartitionDiffer differ = differ(range("2021-05-01", "2021-05-02"));
        PartitionDiff diff = differ.diff(src, dst, true);

        Assertions.assertTrue(diff.getAdds().getPartitionNames().isEmpty(), "adds: " + diff.getAdds());
        Assertions.assertTrue(diff.getDeletes().getPartitionNames().isEmpty(), "deletes: " + diff.getDeletes());
    }

    /**
     * An explicit user-bounded refresh (rejectPartialShapeOverlap=true) that partially overlaps a pending
     * replacement component fails upfront in diff() before any DDL drop/add happens — even if another
     * component (May) was fully covered.
     */
    @Test
    public void testSubRangeRejectsPartialShapeOverlapUpfront() throws Exception {
        RangePartitionDiffer differ = differ(range("2021-05-01", "2021-06-16"));
        differ.setRejectPartialShapeOverlap(true);

        SemanticException ex = Assertions.assertThrows(SemanticException.class,
                () -> differ.diff(fineToCoarseSrc(), fineToCoarseDst(), true));
        Assertions.assertTrue(ex.getMessage().contains("partially overlaps"), ex.getMessage());
        Assertions.assertTrue(ex.getMessage().contains("2021-06-01"), ex.getMessage());
    }

    /**
     * Retaining the layout (EXPLAIN REFRESH) takes precedence over partial-overlap rejection so EXPLAIN
     * neither mutates partitions nor throws on a partial range.
     */
    @Test
    public void testRetainExistingLayoutPrecedesPartialOverlapRejection() throws Exception {
        PCellSortedSet src = cells(Map.of("p20210501_20210601", range("2021-05-01", "2021-06-01")));
        PCellSortedSet dst = cells(Map.of(
                "p20210501_20210502", range("2021-05-01", "2021-05-02"),
                "p20210502_20210503", range("2021-05-02", "2021-05-03")));

        RangePartitionDiffer differ = differ(range("2021-05-15", "2021-05-16"));
        differ.setRetainExistingLayout(true);
        differ.setRejectPartialShapeOverlap(true);
        PartitionDiff diff = differ.diff(src, dst, true);

        Assertions.assertTrue(diff.getAdds().isEmpty(), "adds: " + diff.getAdds());
        Assertions.assertTrue(diff.getDeletes().isEmpty(), "deletes: " + diff.getDeletes());
        Assertions.assertTrue(diff.getReplacementAdds().isEmpty(),
                "replacementAdds: " + diff.getReplacementAdds());
    }

    /** A genuine removal without any replacement keeps the existing behavior. */
    @Test
    public void testGenuineDeleteUnaffected() throws Exception {
        PCellSortedSet src = PCellSortedSet.of();
        PCellSortedSet dst = cells(Map.of("p20210501_20210502", range("2021-05-01", "2021-05-02")));

        RangePartitionDiffer differ = differ(range("2021-01-01", "2022-01-01"));
        PartitionDiff diff = differ.diff(src, dst, true);

        Assertions.assertTrue(diff.getAdds().getPartitionNames().isEmpty());
        Assertions.assertEquals(Collections.singleton("p20210501_20210502"), diff.getDeletes().getPartitionNames());
    }

    /** A pure addition with a bounded range and no deletion hits the empty-deletes short-circuit. */
    @Test
    public void testPureAddWithBoundedRangeUnaffected() throws Exception {
        PCellSortedSet src = cells(Map.of("p20210502_20210503", range("2021-05-02", "2021-05-03")));
        PCellSortedSet dst = PCellSortedSet.of();

        RangePartitionDiffer differ = differ(range("2021-05-01", "2021-06-01"));
        PartitionDiff diff = differ.diff(src, dst, true);

        Assertions.assertEquals(Collections.singleton("p20210502_20210503"), diff.getAdds().getPartitionNames());
        Assertions.assertTrue(diff.getDeletes().getPartitionNames().isEmpty());
    }

    /**
     * With the default (granularity-preserving) mapping, a bounded refresh keeps the previous
     * behavior: out-of-range legacy partitions are still deleted even when their replacement is
     * pruned. This is the semantics relied on by {@code PARTITION BY (col)} / {@code str2date} MVs,
     * so the mirror-specific atomic-replacement rule must not apply there.
     */
    @Test
    public void testDefaultMappingDoesNotPreserveOutOfRangeReplacement() throws Exception {
        RangePartitionDiffer differ = differ(range("2021-06-01", "2021-07-01"));
        PartitionDiff diff = differ.diff(fineToCoarseSrc(), fineToCoarseDst(), false);

        Assertions.assertEquals(Collections.singleton("p20210601_20210701"), diff.getAdds().getPartitionNames());
        // default mapping keeps the old behavior: the out-of-range May day partitions are deleted
        Assertions.assertTrue(diff.getDeletes().containsName("p20210501_20210502"));
        Assertions.assertTrue(diff.getDeletes().containsName("p20210502_20210503"));
        Assertions.assertTrue(diff.getDeletes().containsName("p20210601_20210602"));
        Assertions.assertTrue(diff.getDeletes().containsName("p20210602_20210603"));
    }

    /** A full refresh (no range) keeps the existing migration behavior. */
    @Test
    public void testFullRefreshUnaffected() throws Exception {
        RangePartitionDiffer differ = differ(null);
        PartitionDiff diff = differ.diff(fineToCoarseSrc(), fineToCoarseDst(), true);

        Assertions.assertEquals(
                Set.of("p20210501_20210601", "p20210601_20210701"), diff.getAdds().getPartitionNames());
        Assertions.assertEquals(4, diff.getDeletes().size());
    }

    /**
     * A complete (unbounded) refresh with auto_refresh_partitions_limit only keeps the newest
     * partition. A replacement component outside that window must be left untouched: the old day
     * partitions keep their history instead of being dropped for a coarse partition that this
     * refresh will never materialize.
     */
    @Test
    public void testRefreshLimitKeepsOutOfWindowHistory() throws Exception {
        RangePartitionDiffer differ = differ(null, 1);
        PartitionDiff diff = differ.diff(fineToCoarseSrc(), fineToCoarseDst(), true);

        Assertions.assertEquals(Collections.singleton("p20210601_20210701"),
                diff.getAdds().getPartitionNames());
        // in-window June days are migrated
        Assertions.assertTrue(diff.getDeletes().containsName("p20210601_20210602"));
        Assertions.assertTrue(diff.getDeletes().containsName("p20210602_20210603"));
        // out-of-window May days must be preserved
        Assertions.assertFalse(diff.getDeletes().containsName("p20210501_20210502"));
        Assertions.assertFalse(diff.getDeletes().containsName("p20210502_20210503"));
        Assertions.assertEquals(Collections.singleton("p20210601_20210701"),
                diff.getReplacementAdds().getPartitionNames());
    }

    /** When the limit covers every replacement component, the complete refresh migrates all. */
    @Test
    public void testRefreshLimitCoversAllComponentsMigratesFully() throws Exception {
        RangePartitionDiffer differ = differ(null, 2);
        PartitionDiff diff = differ.diff(fineToCoarseSrc(), fineToCoarseDst(), true);

        Assertions.assertEquals(
                Set.of("p20210501_20210601", "p20210601_20210701"), diff.getAdds().getPartitionNames());
        Assertions.assertEquals(4, diff.getDeletes().size());
        Assertions.assertEquals(
                Set.of("p20210501_20210601", "p20210601_20210701"),
                diff.getReplacementAdds().getPartitionNames());
    }

    /** A bounded refresh keeps using rangeToInclude, regardless of the auto refresh limit. */
    @Test
    public void testRefreshLimitDoesNotAffectBoundedRefresh() throws Exception {
        RangePartitionDiffer differ = differ(range("2021-06-01", "2021-07-01"), 1);
        PartitionDiff diff = differ.diff(fineToCoarseSrc(), fineToCoarseDst(), true);

        Assertions.assertEquals(Collections.singleton("p20210601_20210701"),
                diff.getAdds().getPartitionNames());
        Assertions.assertTrue(diff.getDeletes().containsName("p20210601_20210602"));
        Assertions.assertTrue(diff.getDeletes().containsName("p20210602_20210603"));
        Assertions.assertFalse(diff.getDeletes().containsName("p20210501_20210502"));
        Assertions.assertFalse(diff.getDeletes().containsName("p20210502_20210503"));
    }

    /** A pure addition has no replacement component, so the refresh limit never removes it. */
    @Test
    public void testPureAddOutsideRefreshLimitStillCreated() throws Exception {
        PCellSortedSet src = cells(Map.of("p20210701_20210801", range("2021-07-01", "2021-08-01")));
        PCellSortedSet dst = PCellSortedSet.of();

        RangePartitionDiffer differ = differ(null, 1);
        PartitionDiff diff = differ.diff(src, dst, true);

        Assertions.assertEquals(Collections.singleton("p20210701_20210801"),
                diff.getAdds().getPartitionNames());
        Assertions.assertTrue(diff.getDeletes().isEmpty());
        Assertions.assertTrue(diff.getReplacementAdds().isEmpty());
    }

    /** The limit only applies to shape changes; the default mapping keeps its previous behavior. */
    @Test
    public void testDefaultMappingUnaffectedByRefreshLimit() throws Exception {
        RangePartitionDiffer differ = differ(null, 1);
        PartitionDiff diff = differ.diff(fineToCoarseSrc(), fineToCoarseDst(), false);

        Assertions.assertEquals(
                Set.of("p20210501_20210601", "p20210601_20210701"), diff.getAdds().getPartitionNames());
        Assertions.assertEquals(4, diff.getDeletes().size());
        Assertions.assertTrue(diff.getReplacementAdds().isEmpty());
    }

    /** A complete shape change without a limit records all replacement additions for materialization. */
    @Test
    public void testFullRefreshRecordsReplacementAdds() throws Exception {
        RangePartitionDiffer differ = differ(null);
        PartitionDiff diff = differ.diff(fineToCoarseSrc(), fineToCoarseDst(), true);

        Assertions.assertEquals(
                Set.of("p20210501_20210601", "p20210601_20210701"),
                diff.getReplacementAdds().getPartitionNames());
    }

    /** A bounded shape change records only the replacement additions that are actually applied. */
    @Test
    public void testBoundedRefreshRecordsReplacementAdds() throws Exception {
        RangePartitionDiffer differ = differ(range("2021-06-01", "2021-07-01"));
        PartitionDiff diff = differ.diff(fineToCoarseSrc(), fineToCoarseDst(), true);

        Assertions.assertEquals(Collections.singleton("p20210601_20210701"),
                diff.getReplacementAdds().getPartitionNames());
    }

    /**
     * IVM cannot rebuild the history of a replacement partition, so it must keep the existing
     * layout instead of dropping the old partitions for empty ones.
     */
    @Test
    public void testRetainExistingLayoutSkipsReplacements() throws Exception {
        RangePartitionDiffer differ = differ(null);
        differ.setRetainExistingLayout(true);
        PartitionDiff diff = differ.diff(fineToCoarseSrc(), fineToCoarseDst(), true);

        Assertions.assertTrue(diff.getAdds().isEmpty(), "adds: " + diff.getAdds());
        Assertions.assertTrue(diff.getDeletes().isEmpty(), "deletes: " + diff.getDeletes());
        Assertions.assertTrue(diff.getReplacementAdds().isEmpty(),
                "replacementAdds: " + diff.getReplacementAdds());
    }

    /**
     * Retaining the layout only suppresses replacement components: genuine additions/deletions
     * (no overlapping counterpart) still apply.
     */
    @Test
    public void testRetainExistingLayoutKeepsPureChanges() throws Exception {
        PCellSortedSet src = cells(Map.of(
                "p20210501_20210601", range("2021-05-01", "2021-06-01"),
                "p20210701_20210801", range("2021-07-01", "2021-08-01")));
        PCellSortedSet dst = cells(Map.of(
                "p20210501_20210502", range("2021-05-01", "2021-05-02"),
                "p20210502_20210503", range("2021-05-02", "2021-05-03"),
                "p20210601_20210602", range("2021-06-01", "2021-06-02")));

        RangePartitionDiffer differ = differ(null);
        differ.setRetainExistingLayout(true);
        PartitionDiff diff = differ.diff(src, dst, true);

        // pure addition outside the replacement component is still created
        Assertions.assertEquals(Collections.singleton("p20210701_20210801"),
                diff.getAdds().getPartitionNames());
        // pure deletion outside the replacement component is still dropped
        Assertions.assertEquals(Collections.singleton("p20210601_20210602"),
                diff.getDeletes().getPartitionNames());
        // the May day partitions are kept, and no coarse replacement is recorded
        Assertions.assertFalse(diff.getDeletes().containsName("p20210501_20210502"));
        Assertions.assertFalse(diff.getDeletes().containsName("p20210502_20210503"));
        Assertions.assertTrue(diff.getReplacementAdds().isEmpty(),
                "replacementAdds: " + diff.getReplacementAdds());
    }
}
