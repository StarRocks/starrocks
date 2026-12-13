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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.common.collect.Range;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.PartitionType;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.RangePartitionInfo;
import com.starrocks.catalog.Tuple;
import com.starrocks.catalog.Variant;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.util.concurrent.lock.AutoCloseableLock;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.analyzer.AlterTableClauseAnalyzer;
import com.starrocks.sql.analyzer.AnalyzerUtils;
import com.starrocks.sql.ast.AddPartitionClause;
import com.starrocks.sql.ast.PartitionDesc;
import com.starrocks.sql.ast.PartitionKeyDesc;
import com.starrocks.sql.ast.PartitionValue;
import com.starrocks.sql.ast.SingleRangePartitionDesc;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.TreeMap;

/**
 * Groups a {@link SampleSet}'s rows into per-target-partition buckets ready
 * for the multi-partition pre-split coordinator.
 *
 * <p>For each distinct partition-value tuple in the sample, the grouper
 * formats the {@link Variant} cells through {@link PartitionValueFormatter}
 * (so DATE / DATETIME round-trip into SQL-parseable strings the analyzer
 * accepts), then derives + analyzes an {@link AddPartitionClause} once per
 * distinct value (the analyzer is the expensive step). Raw groups that resolve
 * to the same partition name (e.g. two timestamps in the same day under
 * {@code PARTITION BY date_trunc('day', ts)}) are merged into one logical group
 * so the downstream coordinator sees exactly one entry per partition. The
 * analyzer runs OUTSIDE the table lock, mirroring
 * {@code FrontendServiceImpl#parseAddPartitionClause} (which analyzes without
 * holding the table READ lock; {@code addPartitions} locks later). Only the
 * catalog reads (partition existence, tablet count, row count) are performed
 * under an intensive table READ lock; the lock is released before this method
 * returns so the coordinator can acquire its own WRITE lock for
 * {@code addPartitions}.
 *
 * <p>A manually range-partitioned target ({@link #isManualRangePartitioned}) takes a different
 * resolution step: its partitions are all declared up front, so each sampled tuple is mapped onto
 * the existing partition whose range contains it, and a tuple no range contains is dropped. No
 * {@link AddPartitionClause} is ever built for such a target, so nothing is pre-created.
 *
 * <p>The result is capped at {@link Config#tablet_pre_split_max_partitions_per_load}.
 * Excess partitions (the lightest: fewest input bytes when the sample carries exact per-partition
 * sizes, otherwise fewest sampled rows) are dropped and the
 * {@code tablet_pre_split_partitions_capped} bvar is incremented per drop.
 */
public final class PartitionSampleGrouper {

    private static final Logger LOG = LogManager.getLogger(PartitionSampleGrouper.class);

    private PartitionSampleGrouper() {
    }

    /**
     * @param samples         output of the data-tier sampler; must carry
     *                        {@code partitionSourceTuples} parallel to
     *                        {@code tuples}
     * @param table           load target
     * @param ctx             ConnectContext for the analyzer pass
     * @param dbId            db id for the intensive lock scope
     * @param totalFileBytes  total bytes of the load's input (per {@code Estimates});
     *                        used to apportion {@code estimatedBytes} across groups
     * @param sampledSecondaryIndexMetaIds  authoritative secondary index-id set the
     *                        sampler projected ({@link SampleSet#getSecondaryIndexMetaIds()});
     *                        an existing partition whose currently-resolved secondary
     *                        index-id set differs is dropped as ineligible (a rollup
     *                        appeared or vanished since the sample)
     * @return list of {@link PartitionSamples} sorted heaviest first (by exact
     *         input bytes when the sample carries them, otherwise by sample
     *         count), capped at
     *         {@link Config#tablet_pre_split_max_partitions_per_load}; possibly
     *         empty
     */
    public static List<PartitionSamples> group(SampleSet samples, OlapTable table, ConnectContext ctx,
                                               long dbId, long totalFileBytes,
                                               Set<Long> sampledSecondaryIndexMetaIds) {
        return group(samples, table, ctx, dbId, totalFileBytes, sampledSecondaryIndexMetaIds,
                false, null, PreSplitPartitionScope.unrestricted());
    }

    /** Explicit real/temporary partition variant. Never creates a partition outside the SQL scope. */
    public static List<PartitionSamples> groupSpecified(
            SampleSet samples, OlapTable table, ConnectContext ctx, long dbId, long totalFileBytes,
            Set<Long> sampledSecondaryIndexMetaIds, PreSplitPartitionScope partitionScope) {
        return group(samples, table, ctx, dbId, totalFileBytes, sampledSecondaryIndexMetaIds,
                partitionScope.isTemporary(), null, partitionScope);
    }

    /**
     * Dynamic-overwrite variant. Resolves sampled values to transaction-scoped temporary
     * partitions using the same naming convention as the runtime auto-partition RPC.
     */
    public static List<PartitionSamples> groupTemporary(
            SampleSet samples, OlapTable table, ConnectContext ctx, long dbId, long totalFileBytes,
            Set<Long> sampledSecondaryIndexMetaIds, long transactionId) {
        return group(samples, table, ctx, dbId, totalFileBytes, sampledSecondaryIndexMetaIds,
                true, "txn" + transactionId, PreSplitPartitionScope.unrestricted());
    }

    private static List<PartitionSamples> group(
            SampleSet samples, OlapTable table, ConnectContext ctx, long dbId, long totalFileBytes,
            Set<Long> sampledSecondaryIndexMetaIds, boolean temporaryPartition, String partitionNamePrefix,
            PreSplitPartitionScope partitionScope) {
        List<Tuple> partitionSourceTuples = samples.getPartitionSourceTuples();
        if (partitionSourceTuples.isEmpty()) {
            // Sampler did not project partition source columns (target was unpartitioned).
            return Collections.emptyList();
        }

        PartitionInfo partitionInfo = table.getPartitionInfo();
        List<Column> partitionColumns = partitionInfo.getPartitionColumns(table.getIdToColumn());
        if (partitionColumns.isEmpty()) {
            return Collections.emptyList();
        }
        PartitionValueFormatter[] formatters = new PartitionValueFormatter[partitionColumns.size()];
        for (int i = 0; i < partitionColumns.size(); i++) {
            if (!PartitionValueFormatter.isSupportedColumnType(partitionColumns.get(i))) {
                PreSplitMetrics.recordEligibilitySkip(SkipReason.UNSUPPORTED_PARTITION_COLUMN_TYPE);
                LOG.info("Pre-split: unsupported partition column type {} on table {}",
                        partitionColumns.get(i).getType(), table.getName());
                return Collections.emptyList();
            }
            formatters[i] = new PartitionValueFormatter(partitionColumns.get(i));
        }

        // Pass 1 (no lock): format every row's partition tuple and bucket rows by
        // formatted raw-value key. This is a cheap dedup of identical raw tuples;
        // the analyzer is NOT invoked here.
        Map<List<String>, RawGroup> rawGroups = new LinkedHashMap<>();
        List<Tuple> sortKeyTuples = samples.getTuples();
        for (int rowIndex = 0; rowIndex < sortKeyTuples.size(); rowIndex++) {
            List<Variant> partitionSourceTuple = partitionSourceTuples.get(rowIndex).getValues();
            List<String> formatted = formatPartitionTuple(partitionSourceTuple, formatters);
            if (formatted == null) {
                PreSplitMetrics.recordEligibilitySkip(SkipReason.INVALID_PARTITION_VALUE);
                continue;
            }
            RawGroup group = rawGroups.get(formatted);
            if (group == null) {
                group = new RawGroup(formatted);
                rawGroups.put(formatted, group);
            }
            // Carry the id-tagged secondary-index tuples through only when the sampler
            // projected them; getSecondaryIndexTuples() is empty for single-index targets,
            // so never index into it in that case.
            List<IndexTuple> secondaryIndexTuples = samples.getSecondaryIndexTuples().isEmpty()
                    ? List.of() : samples.getSecondaryIndexTuples().get(rowIndex);
            group.rows.add(new SampleRow(
                    sortKeyTuples.get(rowIndex).getValues(), partitionSourceTuple, secondaryIndexTuples));
        }

        if (rawGroups.isEmpty()) {
            PreSplitMetrics.recordEligibilitySkip(SkipReason.GROUPER_EMPTY);
            return Collections.emptyList();
        }

        boolean manualRange = isManualRangePartitioned(table);
        Map<String, String> scopedCatalogNames = new LinkedHashMap<>();
        List<MergedGroup> mergedGroups;
        // The partition ranges, by lower bound, that take in the input-size tuples no sampled row carries.
        TreeMap<PartitionKey, Entry<String, Range<PartitionKey>>> attributionRanges;
        if (manualRange) {
            // Every partition a manual target can write already exists; resolve against those
            // ranges only, so a sampled value outside all of them never becomes a new partition.
            attributionRanges = existingRanges(table, dbId, partitionScope);
            mergedGroups = groupByExistingRange(attributionRanges, rawGroups.values(), partitionColumns);
            if (mergedGroups.isEmpty()) {
                PreSplitMetrics.recordEligibilitySkip(SkipReason.GROUPER_EMPTY);
                return Collections.emptyList();
            }
        } else {
            // Analyze + merge phase (no lock): resolve each raw group to its target
            // partition name and merge raw groups that resolve to the SAME partition
            // into one logical group. For expression partitioning (e.g.
            // PARTITION BY date_trunc('day', ts)), two raw values within the same day
            // resolve to one partition; without this merge they would emit two
            // PartitionSamples with the same partitionName + oldTabletId, and the
            // coordinator's oldTabletIdToRanges.put would silently drop one.
            //
            // The analyzer runs OUTSIDE the intensive table READ lock here, mirroring
            // the runtime auto-create path: FrontendServiceImpl.parseAddPartitionClause
            // analyzes without holding the table READ lock and addPartitions does its
            // own locking later.
            Map<String, MergedGroup> byPartitionName = new LinkedHashMap<>();
            for (RawGroup rawGroup : rawGroups.values()) {
                AnalyzedClauseEntry entry = analyzeOnce(
                        table, rawGroup.formattedValues, ctx, temporaryPartition, partitionNamePrefix);
                if (entry == null) {
                    PreSplitMetrics.recordEligibilitySkip(SkipReason.INVALID_PARTITION_VALUE);
                    continue;
                }
                MergedGroup merged = byPartitionName.get(entry.partitionName);
                if (merged == null) {
                    // The first raw group that resolves to this partition supplies the
                    // representative formatted values + analyzed clause; later raw
                    // groups resolve to the same partition so their clause is equivalent.
                    merged = new MergedGroup(entry.partitionName, rawGroup.formattedValues, entry.clause);
                    byPartitionName.put(entry.partitionName, merged);
                }
                merged.rows.addAll(rawGroup.rows);
            }

            if (byPartitionName.isEmpty()) {
                PreSplitMetrics.recordEligibilitySkip(SkipReason.GROUPER_EMPTY);
                return Collections.emptyList();
            }

            // Scope phase (no lock): when the INSERT named its target partitions, drop every group that
            // resolves outside that set BEFORE the cap ranks anything. Capping first lets out-of-scope
            // partitions with more sampled rows evict the named target, and the scope check further down
            // then discards whatever the cap kept -- so an explicitly targeted INSERT or overwrite would
            // silently receive no pre-split at all. Resolving here also memoizes the mapping, so the
            // locked pass below does not repeat the range-fallback scan. Catalog name lookups are safe
            // outside the lock for the same reason the analyzer above is: the locked pass re-resolves
            // every partition it actually uses.
            if (partitionScope.isSpecified()) {
                mergedGroups = new ArrayList<>();
                for (MergedGroup group : byPartitionName.values()) {
                    String catalogPartitionName =
                            resolveCatalogPartitionName(table, group, partitionColumns, partitionScope);
                    if (catalogPartitionName == null) {
                        // The sample row belongs to a partition outside the explicit INSERT target.
                        continue;
                    }
                    scopedCatalogNames.put(group.partitionName, catalogPartitionName);
                    mergedGroups.add(group);
                }
                if (mergedGroups.isEmpty()) {
                    PreSplitMetrics.recordEligibilitySkip(SkipReason.GROUPER_EMPTY);
                    return Collections.emptyList();
                }
            } else {
                mergedGroups = new ArrayList<>(byPartitionName.values());
            }
            attributionRanges = analyzedRanges(mergedGroups, partitionColumns);
        }

        // Cap phase (no lock): rank merged groups heaviest-first and trim to the
        // per-load cap BEFORE the catalog lock so both analyzer (already done) and
        // catalog work are bounded for high-cardinality loads.
        // Heaviest means the most input bytes when the sample knows them exactly, else the most sampled rows.
        Map<MergedGroup, Long> exactBytes =
                exactPartitionBytes(samples, mergedGroups, formatters, table, attributionRanges, partitionColumns);
        mergedGroups.sort(exactBytes == null
                ? (left, right) -> Integer.compare(right.rows.size(), left.rows.size())
                : (left, right) -> Long.compare(exactBytes.get(right), exactBytes.get(left)));
        int cap = Config.tablet_pre_split_max_partitions_per_load;
        if (cap > 0 && mergedGroups.size() > cap) {
            for (int i = cap; i < mergedGroups.size(); i++) {
                PreSplitMetrics.recordPartitionCapped();
            }
            mergedGroups = new ArrayList<>(mergedGroups.subList(0, cap));
        }

        long sampleRowCount = sortKeyTuples.size();
        List<PartitionSamples> resolved = new ArrayList<>(mergedGroups.size());

        // Pass 2 (intensive table READ lock): catalog lookups only. The merged
        // groups arrive heaviest-first from the cap phase; that order is preserved
        // (no re-sort) so downstream callers still get a deterministic ordering.
        try (AutoCloseableLock ignored = new AutoCloseableLock(
                new Locker(), dbId, Lists.newArrayList(table.getId()), LockType.READ)) {
            for (MergedGroup group : mergedGroups) {
                long estimatedBytes = exactBytes != null ? exactBytes.get(group) : sampleRowCount == 0 ? 0L :
                        Math.round((double) group.rows.size() / sampleRowCount * totalFileBytes);

                // Resolved by the scope phase above for an explicit target; an unrestricted load
                // writes the deterministic auto-partition name itself.
                String catalogPartitionName =
                        scopedCatalogNames.getOrDefault(group.partitionName, group.partitionName);
                Partition partition = temporaryPartition
                        ? table.getPartition(catalogPartitionName, true)
                        : table.getPartition(catalogPartitionName);
                if (partition == null) {
                    if (manualRange || partitionScope.isSpecified()) {
                        PreSplitMetrics.recordEligibilitySkip(SkipReason.STALE_CATALOG_STATE);
                        continue;
                    }
                    resolved.add(new PartitionSamples(
                            group.formattedValues, catalogPartitionName, false,
                            -1L, -1L, group.clause,
                            ImmutableList.copyOf(group.rows), estimatedBytes));
                    continue;
                }
                PhysicalPartition physicalPartition = partition.getDefaultPhysicalPartition();
                if (physicalPartition == null) {
                    // Catalog raced: partition existed by name but physical partition vanished.
                    PreSplitMetrics.recordEligibilitySkip(SkipReason.STALE_CATALOG_STATE);
                    LOG.info("Pre-split skipped: catalog state changed for partition {} "
                            + "(physical partition missing on table {})",
                            group.partitionName, table.getName());
                    continue;
                }
                MaterializedIndex baseIndex = physicalPartition.getIndex(table.getBaseIndexMetaId());
                if (baseIndex == null) {
                    // Catalog raced: base index dropped between getPartition and getIndex.
                    PreSplitMetrics.recordEligibilitySkip(SkipReason.STALE_CATALOG_STATE);
                    LOG.info("Pre-split skipped: catalog state changed for partition {} "
                            + "(base index missing on table {})",
                            group.partitionName, table.getName());
                    continue;
                }
                if (baseIndex.getTablets().size() != 1
                        || !PreSplitTargets.isEmptyPartition(physicalPartition, baseIndex)) {
                    // Existing partition is non-empty or multi-tablet, so it is not
                    // eligible for pre-split. Record the specific skip reason at the
                    // drop site so operators can tell these apart from a truly empty
                    // grouper result.
                    PreSplitMetrics.recordEligibilitySkip(SkipReason.PARTITION_NOT_ELIGIBLE_POST_CREATE);
                    continue;
                }
                // Resolve every visible index (base + rollups) and confirm the resolved
                // secondary index-id set still matches what the sampler projected. A
                // rollup that appeared or vanished since the sample, or a rollup that no
                // longer resolves (multi-tablet / non-scalar sort key), drops the whole
                // partition -- the authoritative re-check runs again at plan time. The base
                // oldTabletId stays on PartitionSamples; per-index targets are re-resolved
                // at plan time, not carried from here.
                List<IndexPreSplitTarget> indexTargets =
                        PreSplitTargets.resolveVisibleIndexTargets(table, physicalPartition);
                if (indexTargets == null
                        || !resolvedSecondaryIndexMetaIds(indexTargets).equals(sampledSecondaryIndexMetaIds)) {
                    PreSplitMetrics.recordEligibilitySkip(SkipReason.PARTITION_NOT_ELIGIBLE_POST_CREATE);
                    continue;
                }
                long oldTabletId = baseIndex.getTablets().get(0).getId();
                resolved.add(new PartitionSamples(
                        group.formattedValues, catalogPartitionName, true,
                        physicalPartition.getId(), oldTabletId, null,
                        ImmutableList.copyOf(group.rows), estimatedBytes));
            }
        }

        // Do NOT record a second GROUPER_EMPTY when resolved is empty here: the
        // per-drop reasons (PARTITION_NOT_ELIGIBLE_POST_CREATE / STALE_CATALOG_STATE)
        // already explain why each group was dropped. There WERE groups; they were
        // ineligible, not empty. Return the (possibly empty) heaviest-first list.
        return resolved;
    }

    /**
     * Resolves the deterministic auto-partition name to a partition inside the explicit scope.
     * Static overwrite normally hits the direct source-to-temp mapping. For an explicitly named
     * custom real/temp range partition, compare the analyzed fixed range with the catalog range so
     * correctness does not depend on a naming convention.
     */
    private static String resolveCatalogPartitionName(
            OlapTable table, MergedGroup group, List<Column> partitionColumns,
            PreSplitPartitionScope partitionScope) {
        if (!partitionScope.isSpecified()) {
            return null;
        }
        String mapped = partitionScope.mappedCatalogName(group.partitionName);
        if (mapped != null) {
            return mapped;
        }
        if (!(table.getPartitionInfo() instanceof RangePartitionInfo rangePartitionInfo)) {
            return null;
        }
        Range<PartitionKey> sampledRange = rangeFromAnalyzedClause(group.clause, partitionColumns);
        if (sampledRange == null) {
            return null;
        }
        for (String partitionName : partitionScope.catalogPartitionNames()) {
            Partition candidate = table.getPartition(partitionName, partitionScope.isTemporary());
            if (candidate != null && sampledRange.equals(rangePartitionInfo.getRange(candidate.getId()))) {
                return partitionName;
            }
        }
        return null;
    }

    private static Range<PartitionKey> rangeFromAnalyzedClause(
            AddPartitionClause clause, List<Column> partitionColumns) {
        if (clause == null || clause.getResolvedPartitionDescList() == null
                || clause.getResolvedPartitionDescList().size() != 1
                || !(clause.getResolvedPartitionDescList().get(0) instanceof SingleRangePartitionDesc desc)) {
            return null;
        }
        PartitionKeyDesc keyDesc = desc.getPartitionKeyDesc();
        if (keyDesc.getPartitionType() != PartitionKeyDesc.PartitionRangeType.FIXED
                || !keyDesc.hasLowerValues() || !keyDesc.hasUpperValues()) {
            return null;
        }
        try {
            PartitionKey lower = PartitionKey.createPartitionKey(keyDesc.getLowerValues(), partitionColumns);
            PartitionKey upper = PartitionKey.createPartitionKey(keyDesc.getUpperValues(), partitionColumns);
            return Range.closedOpen(lower, upper);
        } catch (Throwable invalidRange) {
            LOG.debug("Pre-split: cannot resolve analyzed range for partition {}: {}",
                    desc.getPartitionName(), invalidRange.getMessage());
            return null;
        }
    }

    /**
     * Whether {@code table} is range-partitioned over plain columns with user-declared partitions --
     * neither automatic nor expression-based, whose partition keys are not the sampled column values.
     */
    static boolean isManualRangePartitioned(OlapTable table) {
        return table.getPartitionInfo().getType() == PartitionType.RANGE;
    }

    /**
     * Cheap pre-sample gate for a manually range-partitioned target: whether any partition the load
     * may write is still empty and single-tablet. A manual table is typically loaded repeatedly, so
     * most of its partitions are ineligible; answering this from the catalog avoids sampling the
     * source only for the grouper to drop every group afterwards. The grouper and the coordinator
     * re-check each partition they actually use.
     */
    static boolean hasEmptySingleTabletPartition(long dbId, OlapTable table, PreSplitPartitionScope partitionScope) {
        try (AutoCloseableLock ignored = new AutoCloseableLock(
                new Locker(), dbId, Lists.newArrayList(table.getId()), LockType.READ)) {
            for (Partition partition : candidatePartitions(table, partitionScope)) {
                PhysicalPartition physicalPartition = partition.getDefaultPhysicalPartition();
                MaterializedIndex baseIndex = physicalPartition == null
                        ? null : physicalPartition.getIndex(table.getBaseIndexMetaId());
                if (baseIndex != null && baseIndex.getTablets().size() == 1
                        && PreSplitTargets.isEmptyPartition(physicalPartition, baseIndex)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * The existing partitions a load into a manually partitioned target may write: the partitions the
     * INSERT named, or every real partition. Names that do not resolve are skipped -- the hook runs
     * before analysis, which is what rejects them. Caller holds the table READ lock.
     */
    private static List<Partition> candidatePartitions(OlapTable table, PreSplitPartitionScope partitionScope) {
        if (!partitionScope.isSpecified()) {
            return new ArrayList<>(table.getPartitions());
        }
        List<Partition> partitions = new ArrayList<>();
        for (String partitionName : partitionScope.catalogPartitionNames()) {
            Partition partition = table.getPartition(partitionName, partitionScope.isTemporary());
            if (partition != null) {
                partitions.add(partition);
            }
        }
        return partitions;
    }

    /**
     * Maps every raw group onto the existing partition whose range contains its partition key and
     * merges groups that land in the same partition. A group matching no range is dropped: for a
     * manual target those rows fail the load anyway, and creating a partition for them is exactly
     * what the load itself would refuse to do.
     */
    private static List<MergedGroup> groupByExistingRange(
            TreeMap<PartitionKey, Entry<String, Range<PartitionKey>>> rangesByLowerBound,
            Collection<RawGroup> rawGroups, List<Column> partitionColumns) {
        Map<String, MergedGroup> byPartitionName = new LinkedHashMap<>();
        for (RawGroup rawGroup : rawGroups) {
            String partitionName;
            try {
                partitionName = containingRangePartition(rangesByLowerBound, rawGroup.formattedValues, partitionColumns);
            } catch (AnalysisException | RuntimeException invalidKey) {
                LOG.debug("Pre-split: cannot build partition key from {}: {}",
                        rawGroup.formattedValues, invalidKey.getMessage());
                PreSplitMetrics.recordEligibilitySkip(SkipReason.INVALID_PARTITION_VALUE);
                continue;
            }
            if (partitionName == null) {
                PreSplitMetrics.recordEligibilitySkip(SkipReason.NO_MATCHING_PARTITION);
                continue;
            }
            MergedGroup merged = byPartitionName.get(partitionName);
            if (merged == null) {
                merged = new MergedGroup(partitionName, rawGroup.formattedValues, null);
                byPartitionName.put(partitionName, merged);
            }
            merged.rows.addAll(rawGroup.rows);
        }
        return new ArrayList<>(byPartitionName.values());
    }

    /**
     * The ranges of the existing partitions a load into a manual target may write, by lower bound. Declared ranges
     * of one partition set never overlap, so the partition that can contain a key is the one with the greatest
     * lower bound not above it.
     */
    private static TreeMap<PartitionKey, Entry<String, Range<PartitionKey>>> existingRanges(
            OlapTable table, long dbId, PreSplitPartitionScope partitionScope) {
        RangePartitionInfo rangePartitionInfo = (RangePartitionInfo) table.getPartitionInfo();
        TreeMap<PartitionKey, Entry<String, Range<PartitionKey>>> rangesByLowerBound = new TreeMap<>();
        try (AutoCloseableLock ignored = new AutoCloseableLock(
                new Locker(), dbId, Lists.newArrayList(table.getId()), LockType.READ)) {
            for (Partition partition : candidatePartitions(table, partitionScope)) {
                Range<PartitionKey> range = rangePartitionInfo.getRange(partition.getId());
                if (range != null && !range.isEmpty()) {
                    rangesByLowerBound.put(range.lowerEndpoint(), Map.entry(partition.getName(), range));
                }
            }
        }
        return rangesByLowerBound;
    }

    /**
     * The range each group's analyzed clause declares, by lower bound. A clause that declares no single fixed
     * range, such as a list partition's, adds none.
     */
    private static TreeMap<PartitionKey, Entry<String, Range<PartitionKey>>> analyzedRanges(
            List<MergedGroup> groups, List<Column> partitionColumns) {
        TreeMap<PartitionKey, Entry<String, Range<PartitionKey>>> rangesByLowerBound = new TreeMap<>();
        for (MergedGroup group : groups) {
            Range<PartitionKey> range = rangeFromAnalyzedClause(group.clause, partitionColumns);
            if (range != null) {
                rangesByLowerBound.put(range.lowerEndpoint(), Map.entry(group.partitionName, range));
            }
        }
        return rangesByLowerBound;
    }

    /** The partition whose range contains {@code formattedValues}, or null when none does. */
    private static String containingRangePartition(
            TreeMap<PartitionKey, Entry<String, Range<PartitionKey>>> rangesByLowerBound,
            List<String> formattedValues, List<Column> partitionColumns) throws AnalysisException {
        List<PartitionValue> values = new ArrayList<>(formattedValues.size());
        for (String formattedValue : formattedValues) {
            values.add(new PartitionValue(formattedValue));
        }
        PartitionKey key = PartitionKey.createPartitionKey(values, partitionColumns);
        Entry<PartitionKey, Entry<String, Range<PartitionKey>>> floor = rangesByLowerBound.floorEntry(key);
        return floor == null || !floor.getValue().getValue().contains(key) ? null : floor.getValue().getKey();
    }

    /**
     * The secondary (non-base) index-meta ids of a base-first
     * {@link IndexPreSplitTarget} list -- the base is always {@code targets.get(0)}.
     */
    private static Set<Long> resolvedSecondaryIndexMetaIds(List<IndexPreSplitTarget> indexTargets) {
        Set<Long> secondaryIds = new HashSet<>();
        for (int i = 1; i < indexTargets.size(); i++) {
            secondaryIds.add(indexTargets.get(i).indexMetaId());
        }
        return secondaryIds;
    }

    /**
     * Each group's input bytes when the sample carries them per partition-source tuple
     * ({@link Estimates#partitionSourceBytes}), or {@code null} when it does not or a sampled tuple has no
     * entry. The data tier carries them when it scanned a subset of the files and read the partition
     * source from each file's path: every file's partition is then known, while the sample's share of rows
     * per partition is skewed by the per-partition file quotas. A group's bytes are the sum over the
     * distinct tuples of its rows, so a partition that several path values map into counts all of them.
     * A tuple that no sampled row carries, such as a path value whose files the file cap left unscanned, adds
     * to the group whose range in {@code attributionRanges} contains it, if any. Only range containment
     * attributes such a tuple, never under list partitioning, where a distinct value is its own partition;
     * it creates no group, so the groups' bytes can sum to less than the sample's total estimate. The bytes
     * are exact for an unfiltered sample and the filtered estimate for a sample of the rows that pass the
     * load's filter.
     */
    private static Map<MergedGroup, Long> exactPartitionBytes(
            SampleSet samples, List<MergedGroup> groups, PartitionValueFormatter[] formatters, OlapTable table,
            TreeMap<PartitionKey, Entry<String, Range<PartitionKey>>> attributionRanges,
            List<Column> partitionColumns) {
        List<Estimates.PartitionSourceBytes> partitionSourceBytes = samples.getEstimates().partitionSourceBytes();
        if (partitionSourceBytes.isEmpty()) {
            return null;
        }
        Map<List<String>, Long> bytesByTuple = new HashMap<>();
        for (Estimates.PartitionSourceBytes entry : partitionSourceBytes) {
            List<String> formatted = formatPartitionTuple(entry.values(), formatters);
            if (formatted != null) {
                bytesByTuple.merge(formatted, entry.bytes(), Long::sum);
            }
        }
        Map<MergedGroup, Set<List<String>>> tuplesByGroup = new HashMap<>();
        Map<String, MergedGroup> groupByPartitionName = new HashMap<>();
        Set<List<String>> sampledTuples = new HashSet<>();
        for (MergedGroup group : groups) {
            Set<List<String>> tuples = new HashSet<>();
            for (SampleRow row : group.rows) {
                List<String> tuple = formatPartitionTuple(row.partitionSourceTuple(), formatters);
                if (!bytesByTuple.containsKey(tuple)) {
                    LOG.info("Pre-split: a sampled partition value of table {} has no exact input size; "
                            + "sizing every partition from its share of the sample", table.getName());
                    return null;
                }
                tuples.add(tuple);
            }
            tuplesByGroup.put(group, tuples);
            groupByPartitionName.put(group.partitionName, group);
            sampledTuples.addAll(tuples);
        }
        for (List<String> tuple : bytesByTuple.keySet()) {
            if (sampledTuples.contains(tuple)) {
                continue;
            }
            String partitionName;
            try {
                partitionName = containingRangePartition(attributionRanges, tuple, partitionColumns);
            } catch (AnalysisException | RuntimeException invalidKey) {
                continue;
            }
            MergedGroup group = partitionName == null ? null : groupByPartitionName.get(partitionName);
            if (group != null) {
                tuplesByGroup.get(group).add(tuple);
            }
        }
        Map<MergedGroup, Long> bytesByGroup = new HashMap<>();
        tuplesByGroup.forEach((group, tuples) ->
                bytesByGroup.put(group, tuples.stream().mapToLong(bytesByTuple::get).sum()));
        return bytesByGroup;
    }

    private static List<String> formatPartitionTuple(List<Variant> partitionSourceTuple,
                                                     PartitionValueFormatter[] formatters) {
        if (partitionSourceTuple.size() != formatters.length) {
            return null;
        }
        List<String> formattedValues = new ArrayList<>(partitionSourceTuple.size());
        for (int i = 0; i < partitionSourceTuple.size(); i++) {
            String formatted;
            try {
                formatted = formatters[i].format(partitionSourceTuple.get(i));
            } catch (RuntimeException e) {
                LOG.debug("Pre-split: failed to format partition cell {}: {}",
                        partitionSourceTuple.get(i), e.getMessage());
                return null;
            }
            if (formatted == null) {
                return null;
            }
            formattedValues.add(formatted);
        }
        return formattedValues;
    }

    /**
     * Build + analyze an {@link AddPartitionClause} for one formatted partition
     * value. Returns {@code null} if the analyzer rejects the value (caller
     * counts under {@link SkipReason#INVALID_PARTITION_VALUE}).
     */
    private static AnalyzedClauseEntry analyzeOnce(
            OlapTable table, List<String> formattedValues, ConnectContext ctx,
            boolean temporaryPartition, String partitionNamePrefix) {
        try {
            AddPartitionClause clause = AnalyzerUtils.getAddPartitionClauseFromPartitionValues(
                    table, Collections.singletonList(formattedValues), temporaryPartition, partitionNamePrefix);
            AlterTableClauseAnalyzer analyzer = new AlterTableClauseAnalyzer(table);
            analyzer.analyze(ctx, clause);
            List<PartitionDesc> resolved = clause.getResolvedPartitionDescList();
            if (resolved == null || resolved.isEmpty()) {
                return null;
            }
            return new AnalyzedClauseEntry(resolved.get(0).getPartitionName(), clause);
        } catch (Throwable t) {
            // Catching Throwable: AnalyzerUtils / AlterTableClauseAnalyzer can throw
            // OutOfRangeException, SemanticException, AnalysisException,
            // IllegalArgumentException, and various other runtime exceptions
            // depending on the partition expression and the input value.
            // Dropping one bad row must not abort the load.
            LOG.debug("Pre-split: analyzer rejected partition values {}: {}", formattedValues, t.getMessage());
            return null;
        }
    }

    /** First-pass per-key bucket of sample rows; analyzer + catalog lookup happen later. */
    private static final class RawGroup {
        private final List<String> formattedValues;
        private final List<SampleRow> rows = new ArrayList<>();

        RawGroup(List<String> formattedValues) {
            this.formattedValues = ImmutableList.copyOf(formattedValues);
        }
    }

    /** Output of {@link #analyzeOnce}: resolved partition name + the analyzed clause. */
    private static final class AnalyzedClauseEntry {
        private final String partitionName;
        private final AddPartitionClause clause;

        AnalyzedClauseEntry(String partitionName, AddPartitionClause clause) {
            this.partitionName = partitionName;
            this.clause = clause;
        }
    }

    /**
     * One logical target partition after raw groups have been merged by resolved
     * partition name. {@code formattedValues} and {@code clause} come from the
     * first raw group that resolved to {@code partitionName}; later raw groups
     * resolve to the same partition so their clause is equivalent. {@code rows}
     * accumulates every merged raw group's rows.
     */
    private static final class MergedGroup {
        private final String partitionName;
        private final List<String> formattedValues;
        private final AddPartitionClause clause;
        private final List<SampleRow> rows = new ArrayList<>();

        MergedGroup(String partitionName, List<String> formattedValues, AddPartitionClause clause) {
            this.partitionName = partitionName;
            this.formattedValues = ImmutableList.copyOf(formattedValues);
            this.clause = clause;
        }
    }
}
