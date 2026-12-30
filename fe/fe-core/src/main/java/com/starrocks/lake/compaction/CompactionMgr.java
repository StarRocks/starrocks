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

package com.starrocks.lake.compaction;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.gson.annotations.SerializedName;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.common.Config;
import com.starrocks.common.Pair;
import com.starrocks.memory.MemoryTrackable;
import com.starrocks.memory.estimate.Estimator;
import com.starrocks.persist.ImageWriter;
import com.starrocks.persist.image.ImageWriterV3;
import com.starrocks.persist.image.SectionId;
import com.starrocks.persist.image.SectionLoader;
import com.starrocks.persist.image.SectionWriter;
import com.starrocks.persist.metablock.SRMetaBlockEOFException;
import com.starrocks.persist.metablock.SRMetaBlockException;
import com.starrocks.persist.metablock.SRMetaBlockID;
import com.starrocks.persist.metablock.SRMetaBlockReader;
import com.starrocks.persist.metablock.SRMetaBlockWriter;
import com.starrocks.persist.proto.PartitionStatisticsPB;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.common.MetaUtils;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import javax.validation.constraints.NotNull;

public class CompactionMgr implements MemoryTrackable {
    private static final Logger LOG = LogManager.getLogger(CompactionMgr.class);

    @SerializedName(value = "partitionStatisticsHashMap")
    private ConcurrentHashMap<PartitionIdentifier, PartitionStatistics> partitionStatisticsHashMap =
            new ConcurrentHashMap<>();

    private Selector selector;
    private Sorter sorter;
    private CompactionScheduler compactionScheduler;

    /**
     *
     * In order to ensure that the input rowsets of compaction still exists when doing publishing version, it is
     * necessary to ensure that the compaction task of the same partition is executed serially, that is, the next
     * compaction task can be executed only after the status of the previous compaction task changes to visible or
     * canceled.
     * So when FE restarted, we should make sure all the active compaction transactions before restarting were tracked,
     * and exclude them from choosing as candidates for compaction.
     *
     * We use `activeCompactionTransactionMap` to track all lake compaction txns that are not published on FE restart.
     * The key of the map is the transaction id related to the compaction task, and the value is table id of the
     * compaction task. It's possible that multiple keys have the same value, because there might be multiple compaction
     * jobs on different partitions with the same table id.
     *
     * Note that, this will prevent all partitions whose tableId is maintained in the map from being compacted
     */
    private final ConcurrentHashMap<Long, Long> remainedActiveCompactionTxnWhenStart = new ConcurrentHashMap<>();

    @VisibleForTesting
    protected ConcurrentHashMap<Long, Long> getRemainedActiveCompactionTxnWhenStart() {
        return remainedActiveCompactionTxnWhenStart;
    }

    public CompactionMgr() {
        try {
            init();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    void init() throws ClassNotFoundException, NoSuchMethodException, InvocationTargetException, InstantiationException,
            IllegalAccessException {
        String packageName = CompactionMgr.class.getPackage().getName();
        Class<?> selectorClazz = Class.forName(packageName + "." + Config.lake_compaction_selector);
        selector = (Selector) selectorClazz.getConstructor().newInstance();

        Class<?> sorterClazz = Class.forName(packageName + "." + Config.lake_compaction_sorter);
        sorter = (Sorter) sorterClazz.getConstructor().newInstance();
    }

    public void setCompactionScheduler(CompactionScheduler compactionScheduler) {
        this.compactionScheduler = compactionScheduler;
    }

    public int getRunningCompactionCount() {
        if (compactionScheduler == null) {
            return 0;
        }
        return compactionScheduler.getRunningCompactions().size();
    }

    public boolean isPartitionCompacting(PartitionIdentifier partition) {
        return compactionScheduler != null && compactionScheduler.getRunningCompactions().containsKey(partition);
    }

    /** The transaction id of the compaction running on the partition, or null when there is none. */
    @Nullable
    public Long getRunningCompactionTxnId(PartitionIdentifier partition) {
        CompactionJob job = compactionScheduler == null ? null : compactionScheduler.getRunningCompactions().get(partition);
        return job == null ? null : job.getTxnId();
    }

    // Total running tablet-level compaction tasks across all running jobs (one task == one tablet
    // still being compacted), the same unit bounded by Config.lake_compaction_max_tasks. This is
    // finer-grained than getRunningCompactionCount(), which counts jobs (one per partition).
    public int getRunningCompactionTaskCount() {
        if (compactionScheduler == null) {
            return 0;
        }
        return compactionScheduler.getRunningTabletCompactionTaskCount();
    }

    public void start() {
        if (compactionScheduler == null) {
            compactionScheduler = new CompactionScheduler(this, GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo(),
                    GlobalStateMgr.getCurrentState().getGlobalTransactionMgr(), GlobalStateMgr.getCurrentState(),
                    Config.lake_compaction_disable_ids);
            GlobalStateMgr.getCurrentState().getConfigRefreshDaemon().registerListener(() -> {
                compactionScheduler.disableTableOrPartitionId(Config.lake_compaction_disable_ids);
                compactionScheduler.updateCompactionAllowlist(
                        Config.lake_compaction_admission_mode, Config.lake_compaction_allow_table_ids);
            });
            compactionScheduler.start();
        }
    }

    /**
     * iterate all transactions and find those with LAKE_COMPACTION labels and are not finished before FE restart
     * or Leader FE changed.
     **/
    public void buildActiveCompactionTransactionMap() {
        Map<Long, Long> activeTxnStates =
                GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getLakeCompactionActiveTxnStats();
        for (Map.Entry<Long, Long> txnState : activeTxnStates.entrySet()) {
            // for lake compaction txn, there can only be one table id for each txn state
            remainedActiveCompactionTxnWhenStart.put(txnState.getKey(), txnState.getValue());
            LOG.info("Found lake compaction transaction not finished on table {}, txn_id: {}", txnState.getValue(),
                    txnState.getKey());
        }
    }

    public void removeFromStartupActiveCompactionTransactionMap(long txnId) {
        if (remainedActiveCompactionTxnWhenStart.isEmpty()) {
            return;
        }
        boolean ret = remainedActiveCompactionTxnWhenStart.keySet().removeIf(key -> key == txnId);
        if (ret) {
            LOG.info("Removed transaction {} from startup active compaction transaction map", txnId);
        }
    }

    public void handleLoadingFinished(PartitionIdentifier partition, long version, long versionTime,
                                      Quantiles compactionScore) {
        PartitionVersion currentVersion = new PartitionVersion(version, versionTime);
        partitionStatisticsHashMap.compute(partition, (k, v) -> {
            if (v == null) {
                v = new PartitionStatistics(partition);
            }
            v.setCurrentVersion(currentVersion);
            v.setCompactionScore(compactionScore);
            return v;
        });
    }

    public void handleCompactionFinished(PartitionIdentifier partition, long version, long versionTime,
                                         Quantiles compactionScore, long txnId, boolean isPartialSuccess) {
        PartitionVersion compactionVersion = new PartitionVersion(version, versionTime);
        partitionStatisticsHashMap.compute(partition, (k, v) -> {
            if (v == null) {
                v = new PartitionStatistics(partition);
            }
            v.setCurrentVersion(compactionVersion);
            v.setCompactionVersion(compactionVersion);
            v.setCompactionScoreAndAdjustPunishFactor(compactionScore, isPartialSuccess);
            return v;
        });
        if (compactionScheduler != null) {
            compactionScheduler.setScoreAfter(partition, compactionScore);
        }
    }

    @NotNull
    List<PartitionStatisticsSnapshot> choosePartitionsToCompact(@NotNull Set<PartitionIdentifier> excludes,
                                                                @NotNull Set<Long> excludeIds) {
        Set<Long> excludeTableOrPartition = new HashSet<>(excludeIds);
        excludeTableOrPartition.addAll(remainedActiveCompactionTxnWhenStart.values());
        return choosePartitionsToCompact(excludeTableOrPartition)
                .stream()
                .filter(p -> !excludes.contains(p.getPartition()))
                .collect(Collectors.toList());
    }

    @NotNull
    List<PartitionStatisticsSnapshot> choosePartitionsToCompact(Set<Long> excludeTableOrPartition) {
        List<PartitionStatisticsSnapshot> selection = sorter.sort(
                selector.select(partitionStatisticsHashMap.values(), excludeTableOrPartition));
        return selection;
    }

    @NotNull
    Set<PartitionIdentifier> getAllPartitions() {
        return new HashSet<>(partitionStatisticsHashMap.keySet());
    }

    @NotNull
    public Collection<PartitionStatistics> getAllStatistics() {
        return partitionStatisticsHashMap.values();
    }

    @Nullable
    public PartitionStatistics getStatistics(PartitionIdentifier identifier) {
        return partitionStatisticsHashMap.get(identifier);
    }

    public double getMaxCompactionScore() {
        return partitionStatisticsHashMap.values().stream().filter(stat -> stat.getCompactionScore() != null)
                .mapToDouble(stat -> stat.getCompactionScore().getMax()).max().orElse(0);
    }

    /**
     * Drop a partition's compaction priority back to DEFAULT once the request that set it is over: a compaction
     * started for it, or it was abandoned before that. ScoreSelector admits a non-DEFAULT priority regardless of
     * its score, so one left behind would start another compaction. A different priority belongs to a request made
     * since then and is kept.
     */
    void resetPriority(PartitionIdentifier partition, PartitionStatistics.CompactionPriority priority) {
        partitionStatisticsHashMap.computeIfPresent(partition, (k, v) -> {
            if (v.getPriority() == priority) {
                v.resetPriority();
            }
            return v;
        });
    }

    // The scheduler holds the table READ lock while setting this deadline.
    void deferCompactionForAlter(PartitionIdentifier partition, long delayMs) {
        PartitionStatistics statistics = getStatistics(partition);
        if (statistics != null) {
            statistics.setAlterCompactionRetryTime(System.currentTimeMillis() + delayMs);
        }
    }

    /**
     * Clears only deadlines caused by an alter. Call after setting the table to NORMAL under its WRITE lock,
     * which prevents the scheduler from seeing the old table state and restoring a just-cleared deadline.
     */
    public void resumeCompactionAfterAlter(long dbId, OlapTable table) {
        for (PhysicalPartition partition : table.getAllPhysicalPartitions()) {
            PartitionStatistics statistics = getStatistics(new PartitionIdentifier(dbId, table.getId(), partition.getId()));
            if (statistics != null) {
                statistics.setAlterCompactionRetryTime(0);
            }
        }
    }

    void enableCompactionAfter(PartitionIdentifier partition, long delayMs) {
        PartitionStatistics statistics = partitionStatisticsHashMap.computeIfPresent(partition, (k, v) -> {
            // FE's follower nodes may have a different timestamp with the leader node.
            v.setNextCompactionTime(System.currentTimeMillis() + delayMs);
            return v;
        });
        if (statistics != null && LOG.isDebugEnabled()) {
            LOG.debug("Enable compaction after {}ms: {}", delayMs, statistics);
        }
    }

    void removePartition(PartitionIdentifier partition) {
        partitionStatisticsHashMap.remove(partition);
    }

    @VisibleForTesting
    public void clearPartitions() {
        partitionStatisticsHashMap.clear();
    }

    @NotNull
    public List<CompactionRecord> getHistory() {
        if (compactionScheduler != null) {
            return compactionScheduler.getHistory();
        } else {
            return Collections.emptyList();
        }
    }

    public void cancelCompaction(long txnId) {
        compactionScheduler.cancelCompaction(txnId);
    }

    public Set<Long> cancelPreviousCompactions(long endTransactionId, long dbId, long tableId,
                                               Set<Long> includePartitionIds) {
        return cancelPreviousCompactions(endTransactionId, dbId, tableId, includePartitionIds, includePartitionIds);
    }

    public Set<Long> cancelPreviousCompactions(long endTransactionId, long dbId, long tableId,
                                               Set<Long> includePartitionIds, Set<Long> abortPartitionIds) {
        return compactionScheduler.cancelPreviousCompactions(endTransactionId, dbId, tableId, includePartitionIds,
                abortPartitionIds);
    }

    public boolean existCompaction(long txnId) {
        return compactionScheduler.existCompaction(txnId);
    }

    public void save(ImageWriter imageWriter) throws IOException, SRMetaBlockException {
        // partitions are added into map after loading, but they are never removed in checkpoint thread.
        // drop partition, drop table, truncate table, drop database, ...
        // all of above will cause partition info change, and it is difficult to call
        // remove partition for every case, so remove non-existed partitions only when writing image
        getAllPartitions()
                .stream()
                .filter(p -> !MetaUtils.isPhysicalPartitionExist(
                        GlobalStateMgr.getCurrentState(), p.getDbId(), p.getTableId(), p.getPartitionId()))
                .forEach(this::removePartition);

        SRMetaBlockWriter writer = imageWriter.getBlockWriter(SRMetaBlockID.COMPACTION_MGR, 1);
        writer.writeJson(this);
        writer.close();
    }

    public void load(SRMetaBlockReader reader) throws IOException, SRMetaBlockException, SRMetaBlockEOFException {
        CompactionMgr compactionManager = reader.readJson(CompactionMgr.class);
        partitionStatisticsHashMap = compactionManager.partitionStatisticsHashMap;
    }

    public long getPartitionStatsCount() {
        return partitionStatisticsHashMap.size();
    }

    public PartitionStatistics triggerManualCompaction(PartitionIdentifier partition) {
        PartitionStatistics statistics = partitionStatisticsHashMap.compute(partition, (k, v) -> {
            if (v == null) {
                v = new PartitionStatistics(partition);
            }
            v.setPriority(PartitionStatistics.CompactionPriority.MANUAL_COMPACT);
            // A new request runs on the next cycle even if the partition is cooling down.
            v.clearCompactionRetryTimes();
            return v;
        });
        LOG.info("Trigger manual compaction, {}", statistics);
        return statistics;
    }

    public PartitionStatistics triggerUnshareCompaction(PartitionIdentifier partition) {
        boolean[] newRequest = new boolean[1];
        PartitionStatistics statistics = partitionStatisticsHashMap.compute(partition, (k, v) -> {
            if (v == null) {
                v = new PartitionStatistics(partition);
            }
            if (v.getCompactionScore() == null) {
                // Score-based selectors discard null scores even for an explicit priority. A
                // synthetic zero score lets UNSHARE run for an empty/new partition as well.
                v.setCompactionScore(new Quantiles(0, 0, 0));
            }
            if (v.getPriority() != PartitionStatistics.CompactionPriority.UNSHARE) {
                // A new request runs on the next cycle even if the partition is cooling down. SplitTabletJob
                // re-triggers a pending UNSHARE on every reshard tick, so keep the retry deadline of a request
                // that is already pending, or one the scheduler deferred would be retried every cycle.
                v.clearCompactionRetryTimes();
                newRequest[0] = true;
            }
            v.setPriority(PartitionStatistics.CompactionPriority.UNSHARE);
            return v;
        });
        // The priority stays UNSHARE until the compaction starts or the request is dropped, so the reshard tick's
        // repeats of a pending request are logged at DEBUG only.
        LOG.log(newRequest[0] ? Level.INFO : Level.DEBUG, "Trigger UNSHARE compaction, {}", statistics);
        return statistics;
    }

    @Override
    public Map<String, Long> estimateCount() {
        return ImmutableMap.of("PartitionStats", (long) partitionStatisticsHashMap.size());
    }

    @Override
    public long estimateSize() {
        return Estimator.estimate(partitionStatisticsHashMap);
    }

    public void save(ImageWriterV3 imageWriter) throws IOException {
        // Match v2 checkpoint cleanup: replay does not remove all dropped physical partitions.
        getAllPartitions().stream()
                .filter(p -> !MetaUtils.isPhysicalPartitionExist(
                        GlobalStateMgr.getCurrentState(), p.getDbId(), p.getTableId(), p.getPartitionId()))
                .forEach(this::removePartition);
        try (SectionWriter writer = imageWriter.beginSection(SectionId.COMPACTION_MGR)) {
            for (PartitionStatistics statistics : partitionStatisticsHashMap.values()) {
                writer.writeEntry(statistics.toProto());
            }
        }
    }

    public List<Pair<SectionId, SectionLoader>> getImageV3Loaders() {
        return List.of(Pair.create(SectionId.COMPACTION_MGR, reader -> {
            partitionStatisticsHashMap = new ConcurrentHashMap<>();
            reader.readEntries(PartitionStatisticsPB.parser(), pb -> {
                PartitionStatistics statistics = PartitionStatistics.fromProto(pb);
                Preconditions.checkArgument(statistics.getPartition() != null,
                        "missing compaction statistics partition");
                partitionStatisticsHashMap.put(statistics.getPartition(), statistics);
            });
        }));
    }
}
