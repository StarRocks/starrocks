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

import com.google.common.base.Preconditions;
import com.google.common.base.Predicates;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Range;
import com.google.common.collect.RangeMap;
import com.google.common.collect.TreeRangeMap;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.mv.MVTimelinessArbiter;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.FeConstants;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.RangeUtils;
import com.starrocks.common.util.concurrent.lock.LockTimeoutException;
import com.starrocks.connector.MVPartitionCellBuilder;
import com.starrocks.connector.PartitionUtil;
import com.starrocks.mv.pct.BaseToMVPartitionMapping;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MvUtils;
import com.starrocks.type.Type;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.threeten.extra.PeriodDuration;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;

// TODO: refactor all related code into this class
/**
 * Compute the Materialized View partition mapping from base table
 * e.g. the MV is PARTITION BY date_trunc('month', dt), and the base table is daily partition, the resulted mv
 * should be a monthly partition
 */
public final class RangePartitionDiffer extends PartitionDiffer {
    private static final Logger LOG = LogManager.getLogger(RangePartitionDiffer.class);
    private static final String INTERSECTED_PARTITION_PREFIX = "_intersected_";

    private final Range<PartitionKey> rangeToInclude;
    private final int partitionTTLNumber;
    private final PeriodDuration partitionTTL;
    private final int autoRefreshPartitionsLimit;
    // When true (e.g. EXPLAIN REFRESH), shape-change replacement components are left untouched so
    // non-executing requests never alter live MV partitions.
    private boolean retainExistingLayout = false;
    // When true (explicit user-bounded refresh), partially overlapping a pending replacement component
    // throws SemanticException before any DDL drop/add happens instead of silently skipping or partially applying.
    private boolean rejectPartialShapeOverlap = false;
    private final PartitionInfo partitionInfo;
    private final List<Column> partitionColumns;
    private final Map<Table, List<Expr>> refBaseTablePartitionExprs;

    public RangePartitionDiffer(MaterializedView mv,
                                MVTimelinessArbiter.QueryRewriteParams queryRewriteParams,
                                Range<PartitionKey> rangeToInclude) {
        super(mv, queryRewriteParams);
        this.partitionInfo = mv.getPartitionInfo();
        this.partitionTTLNumber = mv.getTableProperty().getPartitionTTLNumber();
        this.partitionTTL = mv.getTableProperty().getPartitionTTL();
        this.autoRefreshPartitionsLimit = mv.getTableProperty().getAutoRefreshPartitionsLimit();
        this.partitionColumns = mv.getPartitionInfo().getPartitionColumns(mv.getIdToColumn());
        this.refBaseTablePartitionExprs = mv.getRefBaseTablePartitionExprs();
        this.rangeToInclude = rangeToInclude;
    }

    public void setRetainExistingLayout(boolean retainExistingLayout) {
        this.retainExistingLayout = retainExistingLayout;
    }

    public void setRejectPartialShapeOverlap(boolean rejectPartialShapeOverlap) {
        this.rejectPartialShapeOverlap = rejectPartialShapeOverlap;
    }

    /**
     * Diff considering refresh range and TTL.
     *
     * @param applyAtomicReplacement when {@code true}, a shape change replaces a partition set
     *                               atomically: a component that contains both additions and
     *                               deletions is applied only when the whole component is inside the
     *                               active refresh boundary. The boundary is {@code rangeToInclude}
     *                               for a bounded refresh, or the newest
     *                               {@code auto_refresh_partitions_limit} partitions of the
     *                               prospective partition set for a complete refresh. This is only
     *                               needed for a shape change (the mirror mapper). The default
     *                               mappings are granularity-preserving and keep the previous behavior.
     */
    public PartitionDiff diff(PCellSortedSet srcRangeMap,
                              PCellSortedSet dstRangeMap,
                              boolean applyAtomicReplacement) {
        Map<String, PCell> adds = null;
        PCellSortedSet retentionPruned;
        try {
            PCellSortedSet inRefreshRange = applyRefreshRange(srcRangeMap);
            PCellSortedSet retained = applyRetention(inRefreshRange, srcRangeMap);
            retentionPruned = PCellSortedSet.minusByName(inRefreshRange, retained);
            adds = diffRange(retained, dstRangeMap);
        } catch (Exception e) {
            LOG.warn("failed to prune partitions when creating");
            throw new RuntimeException(e);
        }
        Map<String, PCell> deletes = diffRange(dstRangeMap, srcRangeMap);
        PCellSortedSet replacementAdds = PCellSortedSet.of();
        if ((retainExistingLayout || applyAtomicReplacement) && !deletes.isEmpty()) {
            // Replacement relationships: a source range not matching an existing MV partition is a
            // potential addition, an MV range not matching a source range is a deletion.
            Map<String, PCell> rawAdds = diffRange(srcRangeMap, dstRangeMap);
            if (!rawAdds.isEmpty()) {
                List<ReplacementComponent> components = collectReplacementComponents(rawAdds, deletes);
                if (retainExistingLayout) {
                    keepExistingLayoutForReplacements(components, adds, deletes);
                } else if (rangeToInclude != null) {
                    replacementAdds = applyComponentsFullyInRange(components, adds, deletes);
                } else if (autoRefreshPartitionsLimit > 0) {
                    Set<String> refreshWindow = computeRefreshWindow(rawAdds, dstRangeMap, deletes);
                    replacementAdds = applyComponentsInRefreshWindow(
                            components, refreshWindow, adds, deletes);
                } else {
                    replacementAdds = collectAppliedReplacementAdds(components, adds);
                }
            }
        }
        return new PartitionDiff(PCellSortedSet.of(adds), PCellSortedSet.of(deletes), retentionPruned, replacementAdds);
    }

    /**
     * A bounded refresh (PARTITION START/END) must replace a partition set atomically. When a shape
     * change swaps old fine-grained MV partitions for a coarser merged partition, applying only the
     * in-range half would drop out-of-range history without its replacement or create overlapping
     * partitions.
     *
     * <p>Group the raw diff into connected components by strict overlap (not mere endpoint adjacency):
     * <ul>
     *   <li>Fully inside {@code rangeToInclude}: apply the replacement and collect its additions;</li>
     *   <li>Completely disjoint from {@code rangeToInclude}: leave untouched to preserve out-of-range history;</li>
     *   <li>Partially overlapping {@code rangeToInclude}: reject upfront with {@link SemanticException} when
     *       {@code rejectPartialShapeOverlap} is enabled (explicit user bounded refresh), or leave untouched for
     *       auto-generated continuation batches.</li>
     * </ul>
     */
    private PCellSortedSet applyComponentsFullyInRange(List<ReplacementComponent> components,
                                                       Map<String, PCell> adds,
                                                       Map<String, PCell> deletes) {
        PCellSortedSet replacementAdds = PCellSortedSet.of();
        for (ReplacementComponent component : components) {
            if (!component.isReplacement()) {
                continue;
            }
            if (component.isFullyInRange(rangeToInclude)) {
                component.collectAddsPresentIn(adds, replacementAdds);
            } else if (component.intersects(rangeToInclude)) {
                if (rejectPartialShapeOverlap) {
                    throw new SemanticException(
                            "Cannot refresh materialized view %s on partial range %s: it partially overlaps "
                                    + "pending merged partition range %s, which must be replaced atomically. "
                                    + "Please refresh a range covering %s or run a complete refresh first.",
                            mv.getName(), rangeToInclude, component.range(), component.range());
                }
                component.removeFrom(adds, deletes);
            } else {
                component.removeFrom(adds, deletes);
            }
        }
        return replacementAdds;
    }

    /**
     * Keep the existing MV partitions untouched for every replacement component (both its additions
     * and deletions) when this request must not mutate partition layout (e.g. EXPLAIN REFRESH).
     */
    private void keepExistingLayoutForReplacements(List<ReplacementComponent> components,
                                                   Map<String, PCell> adds,
                                                   Map<String, PCell> deletes) {
        for (ReplacementComponent component : components) {
            if (!component.isReplacement()) {
                continue;
            }
            LOG.info("Materialized view {} keeps partitions {} instead of replacing them with {} "
                            + "because this refresh retains existing partition layout",
                    mv.getName(), component.deleteNames, component.addNames);
            component.removeFrom(adds, deletes);
        }
    }

    /**
     * A complete refresh with {@code auto_refresh_partitions_limit} is bounded by the newest N
     * partitions instead of by a user range. A replacement component is applied only when all its
     * additions are inside that window; otherwise the old partitions are kept untouched so the
     * refresh limit can never turn materialized history into empty partitions.
     */
    private PCellSortedSet applyComponentsInRefreshWindow(List<ReplacementComponent> components,
                                                          Set<String> refreshWindow,
                                                          Map<String, PCell> adds,
                                                          Map<String, PCell> deletes) {
        PCellSortedSet replacementAdds = PCellSortedSet.of();
        List<String> skippedAdds = Lists.newArrayList();
        for (ReplacementComponent component : components) {
            if (!component.isReplacement()) {
                continue;
            }
            if (component.addsAllIn(refreshWindow)) {
                component.collectAddsPresentIn(adds, replacementAdds);
            } else {
                component.removeFrom(adds, deletes);
                skippedAdds.addAll(component.addNames);
            }
        }
        if (!skippedAdds.isEmpty()) {
            LOG.info("Materialized view {} skipped replacement partitions {} outside the "
                            + "auto_refresh_partitions_limit={} refresh window",
                    mv.getName(), skippedAdds, autoRefreshPartitionsLimit);
        }
        return replacementAdds;
    }

    private PCellSortedSet collectAppliedReplacementAdds(List<ReplacementComponent> components,
                                                         Map<String, PCell> adds) {
        PCellSortedSet replacementAdds = PCellSortedSet.of();
        for (ReplacementComponent component : components) {
            if (component.isReplacement()) {
                component.collectAddsPresentIn(adds, replacementAdds);
            }
        }
        return replacementAdds;
    }

    /**
     * The complete-refresh window is the newest {@code autoRefreshPartitionsLimit} partitions of
     * the prospective post-diff partition set. The limit later trims the (smaller) set of
     * partitions that changed, so an addition inside this window is always inside the kept suffix
     * of the changed set too.
     */
    private Set<String> computeRefreshWindow(Map<String, PCell> rawAdds,
                                             PCellSortedSet dstRangeMap,
                                             Map<String, PCell> deletes) {
        PCellSortedSet prospective = PCellSortedSet.of(dstRangeMap);
        for (String name : deletes.keySet()) {
            prospective.removeByName(name);
        }
        prospective.addAll(PCellSortedSet.of(rawAdds));
        prospective.reserveToSize(autoRefreshPartitionsLimit);
        return prospective.getPartitionNames();
    }

    private List<ReplacementComponent> collectReplacementComponents(Map<String, PCell> rawAdds,
                                                                   Map<String, PCell> deletes) {
        List<ReplacementRange> ranges = Lists.newArrayListWithCapacity(rawAdds.size() + deletes.size());
        for (Map.Entry<String, PCell> entry : rawAdds.entrySet()) {
            ranges.add(new ReplacementRange(entry.getKey(), ((PRangeCell) entry.getValue()).getRange(), true));
        }
        for (Map.Entry<String, PCell> entry : deletes.entrySet()) {
            ranges.add(new ReplacementRange(entry.getKey(), ((PRangeCell) entry.getValue()).getRange(), false));
        }
        ranges.sort(Comparator.comparing(range -> range.range.lowerEndpoint()));

        List<ReplacementComponent> components = Lists.newArrayList();
        // Sweep connected components; two ranges are connected only when they strictly overlap.
        PartitionKey lo = null;
        PartitionKey hi = null;
        List<String> addNames = Lists.newArrayList();
        List<String> deleteNames = Lists.newArrayList();
        for (ReplacementRange range : ranges) {
            if (lo == null) {
                lo = range.range.lowerEndpoint();
                hi = range.range.upperEndpoint();
            } else if (range.range.lowerEndpoint().compareTo(hi) < 0) {
                // strict overlap: ranges that only touch at an endpoint (e.g. [05-01,05-02) and
                // [05-02,05-03)) must stay in separate components, otherwise an unrelated genuine
                // deletion and a pure addition would be fused into one replacement component.
                if (range.range.upperEndpoint().compareTo(hi) > 0) {
                    hi = range.range.upperEndpoint();
                }
            } else {
                components.add(new ReplacementComponent(lo, hi, addNames, deleteNames));
                lo = range.range.lowerEndpoint();
                hi = range.range.upperEndpoint();
                addNames = Lists.newArrayList();
                deleteNames = Lists.newArrayList();
            }
            if (range.isAdd) {
                addNames.add(range.name);
            } else {
                deleteNames.add(range.name);
            }
        }
        if (lo != null) {
            components.add(new ReplacementComponent(lo, hi, addNames, deleteNames));
        }
        return components;
    }

    private static final class ReplacementComponent {
        private final PartitionKey lo;
        private final PartitionKey hi;
        private final List<String> addNames;
        private final List<String> deleteNames;

        private ReplacementComponent(PartitionKey lo, PartitionKey hi,
                                     List<String> addNames, List<String> deleteNames) {
            this.lo = lo;
            this.hi = hi;
            this.addNames = addNames;
            this.deleteNames = deleteNames;
        }

        private boolean isReplacement() {
            // pure additions / genuine removals keep the existing behavior
            return !addNames.isEmpty() && !deleteNames.isEmpty();
        }

        private Range<PartitionKey> range() {
            return Range.closedOpen(lo, hi);
        }

        private boolean isFullyInRange(Range<PartitionKey> rangeToInclude) {
            return rangeToInclude.lowerEndpoint().compareTo(lo) <= 0
                    && rangeToInclude.upperEndpoint().compareTo(hi) >= 0;
        }

        private boolean intersects(Range<PartitionKey> rangeToInclude) {
            return rangeToInclude.lowerEndpoint().compareTo(hi) < 0
                    && rangeToInclude.upperEndpoint().compareTo(lo) > 0;
        }

        private boolean addsAllIn(Set<String> names) {
            return names.containsAll(addNames);
        }

        private void collectAddsPresentIn(Map<String, PCell> adds, PCellSortedSet result) {
            for (String name : addNames) {
                PCell cell = adds.get(name);
                if (cell != null) {
                    result.add(name, cell);
                }
            }
        }

        private void removeFrom(Map<String, PCell> adds, Map<String, PCell> deletes) {
            for (String name : addNames) {
                adds.remove(name);
            }
            for (String name : deleteNames) {
                deletes.remove(name);
            }
        }
    }

    private static final class ReplacementRange {
        private final String name;
        private final Range<PartitionKey> range;
        private final boolean isAdd;

        private ReplacementRange(String name, Range<PartitionKey> range, boolean isAdd) {
            this.name = name;
            this.range = range;
            this.isAdd = isAdd;
        }
    }

    /** Narrow to the range this refresh was asked for; unrelated to retention. */
    private PCellSortedSet applyRefreshRange(PCellSortedSet addPartitions) {
        PCellSortedSet res = PCellSortedSet.of(addPartitions);
        if (rangeToInclude != null) {
            res.removeIf(p -> !isRangeIncluded(((PRangeCell) p.cell()).getRange(), rangeToInclude));
        }
        return res;
    }

    /**
     * Drop what partition_ttl / partition_ttl_number say the mv no longer keeps.
     *
     * @param candidates cells to filter, already narrowed to the range this refresh asked for
     * @param countingScope every cell the base implies: partition_ttl_number keeps the mv's newest N measured
     *                      against all of them, not only the ones this refresh is scoped to
     */
    private PCellSortedSet applyRetention(PCellSortedSet candidates, PCellSortedSet countingScope)
            throws AnalysisException {
        PCellSortedSet res = PCellSortedSet.of(candidates);
        if (partitionTTL != null && !partitionTTL.isZero() && partitionInfo.isRangePartition()) {
            Type partitionType = partitionColumns.get(0).getType();
            LocalDateTime ttlTime = LocalDateTime.now().minus(partitionTTL);
            PartitionKey ttlLowerBound;
            if (partitionType.isDatetime()) {
                ttlLowerBound = PartitionKey.ofDateTime(ttlTime);
            } else if (partitionType.isDate()) {
                ttlLowerBound = PartitionKey.ofDate(ttlTime.toLocalDate());
            } else {
                throw new SemanticException("partition_ttl not support partition type: " + partitionType);
            }
            Predicate<Range<PartitionKey>> isOutdated = (p) -> p.upperEndpoint().compareTo(ttlLowerBound) <= 0;

            // filter partitions with ttl
            Iterator<PCellWithName> iterator = res.iterator();
            while (iterator.hasNext()) {
                PCellWithName cellWithName = iterator.next();
                PRangeCell rangeCell = (PRangeCell) cellWithName.cell();
                if (isOutdated.test(rangeCell.getRange())) {
                    iterator.remove();
                }
            }
        }
        if (partitionTTLNumber > 0 && partitionInfo.isRangePartition()) {
            Type partitionType = partitionColumns.get(0).getType();

            // For partition ttl, skip partitions that are shadow partitions or in the future
            Predicate<PCellWithName> isShadowKey = Predicates.alwaysFalse();
            Predicate<PCellWithName> isInFuture = Predicates.alwaysFalse();
            // TODO: convert string type to date as predicate
            if (partitionType.isDateType()) {
                PartitionKey shadowPartitionKey = PartitionKey.createShadowPartitionKey(partitionColumns);
                PartitionKey currentPartitionKey = partitionType.isDatetime() ?
                        PartitionKey.ofDateTime(LocalDateTime.now()) : PartitionKey.ofDate(LocalDate.now());
                isShadowKey = (p) ->
                        ((PRangeCell) p.cell()).getRange().lowerEndpoint().compareTo(shadowPartitionKey) == 0;
                isInFuture = (p) ->
                        ((PRangeCell) p.cell()).getRange().lowerEndpoint().compareTo(currentPartitionKey) > 0;
            }
            // keep partition that either is shadow partition, or larger than current_time
            // and keep only partition_ttl_number of partitions
            Predicate<PCellWithName> finalIsShadowKey = isShadowKey;
            Predicate<PCellWithName> finalIsInFuture = isInFuture;
            List<PCellWithName> ttlCandidate = countingScope
                    .stream()
                    .filter(x -> !finalIsShadowKey.test(x) && !finalIsInFuture.test(x))
                    .collect(Collectors.toList());
            // sort by range descending
            Collections.reverse(ttlCandidate);

            // keep only ttl_number of candidates,
            // since ths list already reversed sorted, grab the sublist
            if (ttlCandidate.size() > partitionTTLNumber) {
                ttlCandidate = ttlCandidate.subList(partitionTTLNumber, ttlCandidate.size());
            } else {
                ttlCandidate.clear();
            }

            // remove partitions in ttl candidate
            Set<String> prunedPartitions = ttlCandidate
                    .stream()
                    .map(PCellWithName::name)
                    .collect(Collectors.toSet());
            res.removeIf(p -> prunedPartitions.contains(p.name()));
        }

        return res;
    }

    public static PartitionDiff simpleDiff(PCellSortedSet srcRangeMap,
                                           PCellSortedSet dstRangeMap) {
        Map<String, PCell> adds = diffRange(srcRangeMap, dstRangeMap);
        Map<String, PCell> deletes = diffRange(dstRangeMap, srcRangeMap);
        return new PartitionDiff(PCellSortedSet.of(adds), PCellSortedSet.of(deletes));
    }

    public static Map<String, PCell> diffRange(PCellSortedSet srcRangeMap,
                                               PCellSortedSet dstRangeMap) {
        Map<String, PCell> result = Maps.newHashMap();
        for (PCellWithName srcEntry : srcRangeMap.getPartitions()) {
            PRangeCell srcRangeCell = (PRangeCell) srcEntry.cell();
            PCell dstCell = dstRangeMap.getPCell(srcEntry.name());
            if (dstCell == null || !RangeUtils.isRangeEqual(srcRangeCell.getRange(), ((PRangeCell) dstCell).getRange())) {
                result.put(srcEntry.name(),
                        new PRangeCell(SyncPartitionUtils.convertToDatePartitionRange(srcRangeCell.getRange())));
            }
        }
        return result;
    }

    /**
     * Check whether `range` is included in `rangeToInclude`. Here we only want to
     * create partitions which is between `start` and `end` when executing
     * `refresh materialized view xxx partition start (xxx) end (xxx)`
     * @param rangeToInclude range to check whether the to be checked range is in
     * @return true if included, else false
     */
    public static boolean isRangeIncluded(Range<PartitionKey> rangeToCheck, Range<PartitionKey> rangeToInclude) {
        if (rangeToInclude == null) {
            return true;
        }
        int lowerCmp = rangeToInclude.lowerEndpoint().compareTo(rangeToCheck.upperEndpoint());
        int upperCmp = rangeToInclude.upperEndpoint().compareTo(rangeToCheck.lowerEndpoint());
        return !(lowerCmp >= 0 || upperCmp <= 0);
    }

    /**
     * Collect the ref base table's partition range map.
     * @return the ref base table's partition range map: <ref base table, partition cells>
     */
    @Override
    public Map<Table, BaseToMVPartitionMapping> syncBaseTablePartitionInfos() {
        Map<Table, List<Column>> partitionTableAndColumn = mv.getRefBaseTablePartitionColumns();
        if (partitionTableAndColumn.isEmpty()) {
            return Maps.newHashMap();
        }

        Map<Table, BaseToMVPartitionMapping> refBaseTablePartitionMap = Maps.newHashMap();
        Optional<Expr> mvPartitionExprOpt = mv.getRangePartitionFirstExpr();
        if (mvPartitionExprOpt.isEmpty()) {
            return Maps.newHashMap();
        }
        try {
            for (Map.Entry<Table, List<Column>> entry : partitionTableAndColumn.entrySet()) {
                Table refBT = entry.getKey();
                List<Column> refBTPartitionColumns = entry.getValue();
                Preconditions.checkArgument(refBTPartitionColumns.size() == 1);
                // Collect the ref base table's partition range map.
                BaseToMVPartitionMapping mapping = MvUtils.readBaseTableUnderLock(mv, refBT, readsBaseTablesUnlocked(),
                        () -> MVPartitionCellBuilder.getPartitionKeyRange(refBT, refBTPartitionColumns.get(0),
                                mvPartitionExprOpt.get(), pinnedRangeFor(refBT)));
                if (mapping.cells() == null) {
                    return null;
                }
                refBaseTablePartitionMap.put(refBT, mapping);
            }
        } catch (StarRocksException | SemanticException | LockTimeoutException e) {
            LOG.warn("Partition differ collects ref base table partition failed.", e);
            return null;
        }
        return refBaseTablePartitionMap;
    }

    /**
     * Merge all ref base tables' partition range map to avoid intersected partitions.
     * @param basePartitionMap all ref base tables' partition range map
     * @return merged partition range map: <partition name, partition range>
     */
    private static PCellSortedSet mergeRBTPartitionKeyMap(Expr mvPartitionExpr,
                                                          Map<Table, PCellSortedSet> basePartitionMap) {
        if (basePartitionMap.size() == 1) {
            PCellSortedSet first = basePartitionMap.values().iterator().next();
            return first;
        }
        RangeMap<PartitionKey, String> addRanges = TreeRangeMap.create();
        for (Map.Entry<Table, PCellSortedSet> entry : basePartitionMap.entrySet()) {
            PCellSortedSet tRangeCells = entry.getValue();
            for (PCellWithName add : tRangeCells.getPartitions()) {
                // If the base table's partition granularity is different with mv's, we need to normalize it first.
                PCellWithName normalizedPCell = PCellWithName.toNormalizedCell(add, mvPartitionExpr);
                String newPCellName = normalizedPCell.name();
                PRangeCell newPCell = (PRangeCell) normalizedPCell.cell();

                // TODO: we may implement a new `merge` method in `TreeRangeMap` to merge intersected partitions later.
                Range<PartitionKey> newPCellRange = newPCell.getRange();
                Map<Range<PartitionKey>, String> intersectedRange = addRanges.subRangeMap(newPCellRange).asMapOfRanges();
                if (intersectedRange.isEmpty()) {
                    addRanges.put(newPCellRange, newPCellName);
                } else {
                    // To be compatible old version, skip to rename partition name if the intersected partition is the same.
                    if (intersectedRange.size() == 1) {
                        Range<PartitionKey> existingRange = intersectedRange.keySet().iterator().next();
                        if (existingRange.equals(newPCellRange)) {
                            continue;
                        }
                    }
                    addRanges.merge(newPCellRange, newPCellName, (o, n) ->
                            String.format("%s_%s_%s", INTERSECTED_PARTITION_PREFIX, o, n));
                }
            }
        }
        PCellSortedSet result = PCellSortedSet.of();
        for (Map.Entry<Range<PartitionKey>, String> entry : addRanges.asMapOfRanges().entrySet()) {
            String partitionName = entry.getValue();
            Range<PartitionKey> partitionRange = entry.getKey();
            if (isNeedsRenamePartitionName(partitionName, partitionRange, result)) {
                String mvPartitionName = SyncPartitionUtils.getMVPartitionName(mvPartitionExpr, entry.getKey());
                result.add(mvPartitionName, PRangeCell.of(partitionRange));
            } else {
                result.add(partitionName, PRangeCell.of(partitionRange));
            }
        }
        return result;
    }

    /**
     * Check whether the partition name needs to be renamed.
     * @param partitionName: mv temp partition name
     * @param partitionRange: associated partition range
     * @param partitionMap : the partition map to check
     * @return true if needs to rename, else false
     */
    private static boolean isNeedsRenamePartitionName(String partitionName,
                                                      Range<PartitionKey> partitionRange,
                                                      PCellSortedSet partitionMap) {
        // if the partition name is intersected with other partitions, rename it.
        if (partitionName.startsWith(INTERSECTED_PARTITION_PREFIX)) {
            return true;
        }
        // if the partition name is already in the partition map, and the partition range is different, rename it.
        PRangeCell existingCell = (PRangeCell) partitionMap.getPCell(partitionName);
        if (existingCell != null && !existingCell.getRange().equals(partitionRange)) {
            return true;
        }
        return false;
    }

    /**
     * Compute the partition difference between materialized view and all ref base tables.
     * @param rangeToInclude: <partition start, partition end> pair
     * @return MvPartitionDiffResult: the result of partition difference
     */
    @Override
    public PartitionDiffResult computePartitionDiff(Range<PartitionKey> rangeToInclude) {
        Map<Table, BaseToMVPartitionMapping> rBTPartitionMap = syncBaseTablePartitionInfos();
        return computePartitionDiff(rangeToInclude, rBTPartitionMap);
    }

    @Override
    public PartitionDiffResult computePartitionDiff(Range<PartitionKey> rangeToInclude,
                                                    Map<Table, BaseToMVPartitionMapping> refBaseTablePartitionMap) {
        Map<Table, List<Column>> refBaseTablePartitionColumns = mv.getRefBaseTablePartitionColumns();
        Preconditions.checkArgument(!refBaseTablePartitionColumns.isEmpty(),
                "The partition columns of the ref base tables of materialized view %s are not analyzed " +
                        "(active: %s, inactive reason: %s). Its metadata was probably reset by a concurrent change, " +
                        "for example ALTER MATERIALIZED VIEW ... INACTIVE or ACTIVE; retry the operation.",
                mv.getName(), mv.isActive(), mv.getInactiveReason());
        // get the materialized view's partition range map
        PCellSortedSet mvPartitionCells = mv.getRangePartitionMap();

        // merge all ref base tables' partition range map to avoid intersected partitions
        Optional<Expr> mvPartitionExprOpt = mv.getRangePartitionFirstExpr();
        if (mvPartitionExprOpt.isEmpty()) {
            return null;
        }
        Expr mvPartitionExpr = mvPartitionExprOpt.get();
        Map<Table, PCellSortedSet> refBaseTableCells = BaseToMVPartitionMapping.extractCells(refBaseTablePartitionMap);
        PCellSortedSet mergedRBTPartitionKeyMap = mergeRBTPartitionKeyMap(mvPartitionExpr, refBaseTableCells);
        if (mergedRBTPartitionKeyMap == null) {
            LOG.warn("Merge materialized view {} with base tables failed.", mv.getName());
            return null;
        }
        boolean mirrorBasePartition = mv.getTableProperty().enableMvMirrorBasePartition();
        // only used for checking unaligned partitions in unit test
        if (FeConstants.runningUnitTest) {
            // Check unaligned partitions, unaligned partitions may cause uncorrected result which is not supported for now.
            List<PartitionDiff> rangePartitionDiffList = Lists.newArrayList();
            for (Table refBaseTable : refBaseTablePartitionColumns.keySet()) {
                Preconditions.checkArgument(refBaseTablePartitionMap.containsKey(refBaseTable));
                RangePartitionDiffer differ = new RangePartitionDiffer(mv, queryRewriteParams, rangeToInclude);
                differ.setRetainExistingLayout(retainExistingLayout);
                // Keep rejectPartialShapeOverlap=false for per-table alignment checks: if only one
                // base table merged a month while another is still daily, mergedRBTPartitionKeyMap
                // splits them into daily cells with no actual shape change.
                PCellSortedSet basePartitionMap = refBaseTableCells.get(refBaseTable);
                PartitionDiff diff = PartitionUtil.getPartitionDiff(mvPartitionExpr, basePartitionMap,
                        mvPartitionCells, differ, mirrorBasePartition);
                rangePartitionDiffList.add(diff);
            }
            PartitionDiff.checkRangePartitionAligned(rangePartitionDiffList);
        }
        // NOTE: Use all refBaseTables' partition range to compute the partition difference between MV and refBaseTables.
        // Merge all deletes of each refBaseTab's diff may cause dropping needed partitions, the deletes should use
        // `bigcap` rather than `bigcup`.
        // Diff_{adds} = P_{\bigcup_{baseTables}^{}} \setminus  P_{MV} \\
        //             = \bigcup_{baseTables} P_{baseTable}\setminus P_{MV}
        //
        // Diff_{deletes} = P_{MV} \setminus P_{\bigcup_{baseTables}^{}} \\
        //                = \bigcap_{baseTables} P_{MV}\setminus P_{baseTable}
        RangePartitionDiffer differ = queryRewriteParams.isQueryRewrite() ? null
                : new RangePartitionDiffer(mv, queryRewriteParams, rangeToInclude);
        if (differ != null) {
            differ.setRetainExistingLayout(retainExistingLayout);
            differ.setRejectPartialShapeOverlap(rejectPartialShapeOverlap);
        }
        PartitionDiff rangePartitionDiff = PartitionUtil.getPartitionDiff(mvPartitionExpr, mergedRBTPartitionKeyMap,
                mvPartitionCells, differ, mirrorBasePartition);
        if (rangePartitionDiff == null) {
            LOG.warn("Materialized view compute partition difference with base table failed: rangePartitionDiff is null.");
            return null;
        }
        return new PartitionDiffResult(refBaseTablePartitionMap,
                mvPartitionCells, rangePartitionDiff);
    }

    public static void updatePartitionRefMap(Map<String, Map<Table, PCellSortedSet>> result,
                                             String partitionKey,
                                             Table table, PCellWithName partitionValue) {
        result.computeIfAbsent(partitionKey, k -> new HashMap<>())
                .computeIfAbsent(table, k -> PCellSortedSet.of())
                .add(partitionValue);
    }

    /**
     * Update the base table partition name to its intersected materialized view names into result.
     * @param result : the final result: BaseTable -> <BaseTablePartitionName -> Set<MVPartitionName>>
     * @param baseTable:: to update the base table
     * @param baseTablePartitionName: base table partition name
     * @param mvPartitionName: materialized view partition name
     */
    public static void updateTableRefMap(Map<Table, PCellSetMapping> result,
                                         Table baseTable,
                                         String baseTablePartitionName,
                                         PCellWithName mvPartitionName) {
        result.computeIfAbsent(baseTable, k -> PCellSetMapping.of())
                .put(baseTablePartitionName, mvPartitionName);
    }

    private static void initialMvRefMap(Map<String, Map<Table, PCellSortedSet>> result,
                                        NavigableSet<PCellWithName> partitionRanges,
                                        Table table) {
        partitionRanges.stream()
                .forEach(cellPlus -> {
                    result.computeIfAbsent(cellPlus.name(), k -> new HashMap<>())
                            .computeIfAbsent(table, k -> PCellSortedSet.of());
                });
    }

    public static void initialBaseRefMap(Map<Table, PCellSetMapping> result,
                                         Table table, PCellWithName partitionRange) {
        result.computeIfAbsent(table, k -> PCellSetMapping.of()).put(partitionRange.name());
    }

    /**
     * Generate the reference map between the base table and the mv.
     * @param basePartitionMaps src partition sorted set of the base table
     * @param mvPartitionMap mv partition sorted set
     * @return base table -> <partition name, mv partition names> mapping
     */
    @Override
    public Map<Table, PCellSetMapping> generateBaseRefMap(Map<Table, PCellSortedSet> basePartitionMaps,
                                                          PCellSortedSet mvPartitionMap) {
        Map<Table, PCellSetMapping> result = Maps.newHashMap();
        if (mvPartitionMap.isEmpty()) {
            for (Map.Entry<Table, PCellSortedSet> entry : basePartitionMaps.entrySet()) {
                Table baseTable = entry.getKey();
                PCellSortedSet refreshedPartitions = entry.getValue();
                for (PCellWithName baseRange : refreshedPartitions.getPartitions()) {
                    initialBaseRefMap(result, baseTable, baseRange);
                }
            }
            return result;
        }

        List<PCellWithName> mvRanges = mvPartitionMap.getPartitions().stream().toList();
        for (Map.Entry<Table, PCellSortedSet> entry : basePartitionMaps.entrySet()) {
            Table baseTable = entry.getKey();
            PCellSortedSet refreshedPartitions = entry.getValue();
            if (refreshedPartitions.isEmpty()) {
                continue;
            }
            Preconditions.checkState(refBaseTablePartitionExprs.containsKey(baseTable));
            List<Expr> partitionExprs = refBaseTablePartitionExprs.get(baseTable);
            Preconditions.checkArgument(partitionExprs.size() == 1);
            List<PCellWithName.PCellWithNorm> baseRanges =
                    PCellWithName.normalizePCellWithNames(mv, baseTable, refreshedPartitions, partitionExprs.get(0));
            buildBaseToMvIntersectionsMapping(result, baseRanges, mvRanges, baseTable);
        }
        return result;
    }

    /**
     * Optimized intersection finding for base-to-MV mapping using merge-join approach.
     * Time complexity: O(B * M) in worst case with many overlaps, O(B + M) in best case
     *
     * This method finds all MV ranges that intersect with each base range.
     * For each base range, we find all MV ranges that intersect with it.
     */
    private void buildBaseToMvIntersectionsMapping(Map<Table, PCellSetMapping> result,
                                                   List<PCellWithName.PCellWithNorm> baseRanges,
                                                   List<PCellWithName> mvRanges,
                                                   Table baseTable) {
        int mvStartIndex = 0;  // Track where to start searching for each base range

        for (int baseIndex = 0; baseIndex < baseRanges.size(); baseIndex++) {
            PCellWithName.PCellWithNorm basePCellWithNorm = baseRanges.get(baseIndex);

            PCellWithName baseRange = basePCellWithNorm.normalized();
            Range<PartitionKey> basePartitionRange = ((PRangeCell) baseRange.cell()).getRange();
            PCellWithName origBasePCell = basePCellWithNorm.basePCell();

            boolean foundIntersection = false;
            // For each base range, scan MV ranges starting from mvStartIndex
            int mvIndex = mvStartIndex;
            while (mvIndex < mvRanges.size()) {
                // check query rewrite exhausted
                queryRewriteParams.checkQueryRewriteExhausted();

                PCellWithName mvRange = mvRanges.get(mvIndex);
                Range<PartitionKey> mvPartitionRange = ((PRangeCell) mvRange.cell()).getRange();
                // If MV range ends before base range starts, skip it and update mvStartIndex
                if (mvPartitionRange.upperEndpoint().compareTo(basePartitionRange.lowerEndpoint()) <= 0) {
                    if (mvIndex == mvStartIndex) {
                        mvStartIndex++;  // This MV range won't intersect with any future base ranges
                    }
                    mvIndex++;
                    continue;
                }

                // If MV range starts after base range ends, no more intersections for this base range
                if (mvPartitionRange.lowerEndpoint().compareTo(basePartitionRange.upperEndpoint()) >= 0) {
                    break;
                }

                // Base Table:
                //  p1: [2023-01-01, 2023-02-01)
                //  p2: [2023-01-01, 2023-02-01)  ← Same range, different name
                //
                //MV:
                //  mv1: [2023-01-01, 2023-02-01)
                //
                //Result: Both p1 and p2 correctly map to mv1
                updateTableRefMap(result, baseTable, origBasePCell.name(), mvRange);
                foundIntersection = true;
                mvIndex++;
            }

            // If no intersection found, initialize empty mapping
            if (!foundIntersection) {
                initialBaseRefMap(result, baseTable, origBasePCell);
            }
        }
    }


    /**
     * Generate the mapping from materialized view partition to base table partition.
     * @param mvPCells : materialized view partition sorted set
     * @param baseTablePCells: base table partition sorted set map
     * @return mv partition name -> <base table, base partition names> mapping
     */
    @Override
    public Map<String, Map<Table, PCellSortedSet>> generateMvRefMap(PCellSortedSet mvPCells,
                                                                    Map<Table, PCellSortedSet> baseTablePCells) {
        Map<String, Map<Table, PCellSortedSet>> result = Maps.newHashMap();
        if (mvPCells.isEmpty()) {
            return result;
        }
        // Convert to lists for efficient merge-join operations
        List<PCellWithName> mvRanges = new ArrayList<>(mvPCells.getPartitions());
        for (Map.Entry<Table, PCellSortedSet> entry : baseTablePCells.entrySet()) {
            Table baseTable = entry.getKey();
            PCellSortedSet refreshedPartitions = entry.getValue();
            if (refreshedPartitions.isEmpty()) {
                continue;
            }
            // Initialize empty mappings for this base table
            initialMvRefMap(result, mvPCells.getPartitions(), baseTable);
            Preconditions.checkState(refBaseTablePartitionExprs.containsKey(baseTable));
            List<Expr> partitionExprs = refBaseTablePartitionExprs.get(baseTable);
            Preconditions.checkArgument(partitionExprs.size() == 1);
            // Convert base ranges to list for efficient access
            List<PCellWithName.PCellWithNorm> baseRanges =
                    PCellWithName.normalizePCellWithNames(mv, baseTable, refreshedPartitions, partitionExprs.get(0));
            // Use merge-join optimization for sorted ranges
            buildMVToBaseIntersectionMapping(result, mvRanges, baseRanges, baseTable);
        }
        return result;
    }

    /**
     * Optimized intersection finding using merge-join approach for sorted ranges.
     * Time complexity: O(M * N) in worst case with many overlaps, O(M + N) in best case
     *
     * This method finds all intersections between MV ranges and base ranges.
     * For each MV range, we find all base ranges that intersect with it.
     */
    private void buildMVToBaseIntersectionMapping(Map<String, Map<Table, PCellSortedSet>> result,
                                                  List<PCellWithName> mvRanges,
                                                  List<PCellWithName.PCellWithNorm> baseRanges,
                                                  Table baseTable) {
        int baseStartIndex = 0;  // Track where to start searching for each MV range

        for (int mvIndex = 0; mvIndex < mvRanges.size(); mvIndex++) {
            PCellWithName mvRange = mvRanges.get(mvIndex);
            Range<PartitionKey> mvPartitionRange = ((PRangeCell) mvRange.cell()).getRange();

            // For each MV range, scan base ranges starting from baseStartIndex
            int baseIndex = baseStartIndex;
            while (baseIndex < baseRanges.size()) {
                // check query rewrite exhausted
                queryRewriteParams.checkQueryRewriteExhausted();

                PCellWithName.PCellWithNorm basePCellWithNorm = baseRanges.get(baseIndex);
                PCellWithName baseRange = basePCellWithNorm.normalized();
                Range<PartitionKey> basePartitionRange = ((PRangeCell) baseRange.cell()).getRange();

                // If base range ends before MV range starts, skip it and update baseStartIndex
                if (basePartitionRange.upperEndpoint().compareTo(mvPartitionRange.lowerEndpoint()) <= 0) {
                    if (baseIndex == baseStartIndex) {
                        baseStartIndex++;  // This base range won't intersect with any future MV ranges
                    }
                    baseIndex++;
                    continue;
                }

                // If base range starts after MV range ends, no more intersections for this MV range
                if (basePartitionRange.lowerEndpoint().compareTo(mvPartitionRange.upperEndpoint()) >= 0) {
                    break;
                }

                // MV:
                //  mv1: [0, 10)
                //  mv2: [10, 20)
                //  mv3: [20, 30)
                //
                //Base:
                //  b1: [5, 15)   ← Overlaps with mv1 AND mv2
                //  b2: [15, 25)  ← Overlaps with mv2 AND mv3
                //
                //Result: All intersections correctly found:
                //  b1 → {mv1, mv2}
                //  b2 → {mv2, mv3}
                PCellWithName origBasePCell = basePCellWithNorm.basePCell();
                updatePartitionRefMap(result, mvRange.name(), baseTable, origBasePCell);
                baseIndex++;
            }
        }
    }
}