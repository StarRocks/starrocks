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

package com.starrocks.load.routineload;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.common.LoadException;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.Pair;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.Status;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.common.util.KafkaUtil;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.lake.CommitRateLimiter;
import com.starrocks.lake.compaction.CompactionMgr;
import com.starrocks.lake.compaction.PartitionIdentifier;
import com.starrocks.lake.compaction.PartitionStatistics;
import com.starrocks.lake.compaction.Quantiles;
import com.starrocks.load.Load;
import com.starrocks.load.loadv2.LoadJob;
import com.starrocks.load.streamload.StreamLoadInfo;
import com.starrocks.load.streamload.StreamLoadMgr;
import com.starrocks.load.streamload.StreamLoadTask;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.DefaultCoordinator;
import com.starrocks.qe.QeProcessorImpl;
import com.starrocks.qe.scheduler.Coordinator;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.sql.LoadPlanner;
import com.starrocks.system.ComputeNode;
import com.starrocks.task.LoadEtlTask;
import com.starrocks.thrift.TKafkaRLTaskProgress;
import com.starrocks.thrift.TKafkaScanRange;
import com.starrocks.thrift.TKafkaScanRangeReport;
import com.starrocks.thrift.TLoadJobType;
import com.starrocks.thrift.TLoadSourceType;
import com.starrocks.thrift.TQueryOptions;
import com.starrocks.thrift.TRLTaskTxnCommitAttachment;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.transaction.CommitRateExceededException;
import com.starrocks.transaction.PartitionCommitInfo;
import com.starrocks.transaction.TableCommitInfo;
import com.starrocks.transaction.TabletCommitInfo;
import com.starrocks.transaction.TabletFailInfo;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.TransactionStatus;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Executes one round of a Kafka routine load job in the coordinated execution mode.
 *
 * <p>The partitions of the round that have new data are split into instances, each consuming its partitions on one
 * node. LoadPlanner plans them as one load with a Kafka scan range per instance, a Coordinator runs it, and FE commits
 * it in one transaction whose attachment carries the offsets the instances consumed. The txn callbacks of the job then
 * advance its progress and create the next round, as they do for a task that a BE commits.
 */
class CoordinatedRoundExecutor {
    private static final Logger LOG = LogManager.getLogger(CoordinatedRoundExecutor.class);

    // The reason a round aborts with when it consumed nothing after all, e.g. because the cached latest offsets were
    // ahead of what the consumers could read. It is not a failure, so the next round waits only the load interval.
    static final String NO_DATA_CONSUMED = "no data was consumed from upstream";
    // Load errors that every retry hits again, so the job pauses on them; the same list as the BE's
    // non_retryable_load_errors.h, which flags them for the tasks a BE commits.
    private static final List<String> NON_RETRYABLE_LOAD_ERRORS = List.of("primary key size exceed the limit.");
    // the reason a round aborts with when a round before it aborted, so that its consumption follows offsets that are
    // not committed
    static final String PREVIOUS_ROUND_ABORTED = "the routine load round before it was aborted";
    // the round's data is written, but the round before it did not commit before this round's transaction times out
    static final String PREVIOUS_ROUND_NOT_COMMITTED_IN_TIME = "the routine load round before it did not commit in time";
    // the commit waited for the ingestion slowdown when the thread was interrupted, as by a demotion
    static final String COMMIT_WAIT_INTERRUPTED = "interrupted while the commit waited for the ingestion slowdown";
    // A round that ran to its consume time limit caught up with its source when what the source holds beyond it would
    // take the round's own rate no longer than this, or a fifth of the round: the messages that arrived while its
    // instances finished. A job falling behind leaves more every round.
    @VisibleForTesting
    static final long CAUGHT_UP_SLACK_MS = 2000;
    // Under the ingestion slowdown of the target table, a commit waits its write time times the slowdown factor. A
    // round then consumes for at most this share of its timeout divided by one plus that factor, so that it commits in
    // time, and for no less than MIN_SLOWDOWN_CONSUME_MS.
    @VisibleForTesting
    static final double SLOWDOWN_TIMEOUT_SHARE = 0.5;
    @VisibleForTesting
    static final long MIN_SLOWDOWN_CONSUME_MS = 1000;
    // A scan range keeps consuming every partition until they have all been at their end, with no new message, for
    // the load interval or this long, whichever is shorter. A short wait would end a round between two batches of a
    // continuous stream; a long one would delay committing a round that caught up.
    static final long MAX_IDLE_END_MS = 1000;

    private final KafkaTaskInfo task;
    private final KafkaRoutineLoadJob job;
    private final RoutineLoadMgr routineLoadMgr;
    // the node of each instance and the partitions it consumes, with the offsets to consume from
    private final List<Pair<Long, Map<Integer, Long>>> instances = new ArrayList<>();
    private boolean slotsTaken = false;
    private long txnBeginMs = -1;
    private Database db;
    private OlapTable table;
    private TUniqueId loadId;
    private Coordinator coordinator;
    // The source the scan ranges of the round were built from, which its offset queries and its consumer group offsets
    // go to as well: an ALTER of the paused job may change the job's brokers or group while the round finishes.
    private ConsumerGroupOffsetCommitter.Source source;

    CoordinatedRoundExecutor(KafkaTaskInfo task, RoutineLoadMgr routineLoadMgr) {
        this.task = task;
        this.job = (KafkaRoutineLoadJob) task.getJob();
        this.routineLoadMgr = routineLoadMgr;
    }

    /**
     * Returns whether the round can run coordinated: every node that takes the routine load tasks of the job's
     * warehouse reports that it consumes Kafka scan ranges. During a rolling upgrade the rounds run in the classic way
     * until all of them do.
     */
    boolean canRunCoordinated() {
        Set<Long> nodeIds = getEligibleNodeIds();
        if (nodeIds.isEmpty()) {
            return false;
        }
        for (long nodeId : nodeIds) {
            ComputeNode node = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo()
                    .getBackendOrComputeNode(nodeId);
            if (node == null || !node.isKafkaScanRangeSupported()) {
                return false;
            }
        }
        return true;
    }

    // The available nodes that take the routine load tasks of the job's warehouse. In shared-data mode only those of the
    // round's CN group: the scheduler places the scan ranges of the round on the nodes of that group alone, and the
    // slots of the warehouse cover all of its CN groups.
    private Set<Long> getEligibleNodeIds() {
        ComputeResource computeResource = task.getComputeResource();
        boolean inCnGroupOnly = RunMode.isSharedDataMode() && computeResource != null;
        Set<Long> nodeIds = new HashSet<>();
        for (long nodeId : routineLoadMgr.getSlotNodeIds(task.getWarehouseId())) {
            ComputeNode node = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo()
                    .getBackendOrComputeNode(nodeId);
            if (node != null && node.isAvailable() && (!inCnGroupOnly || isInCnGroup(node, computeResource))) {
                nodeIds.add(nodeId);
            }
        }
        return nodeIds;
    }

    private static boolean isInCnGroup(ComputeNode node, ComputeResource computeResource) {
        return node.getWarehouseId() == computeResource.getWarehouseId()
                && node.getWorkerGroupId() == computeResource.getWorkerGroupId();
    }

    /**
     * Splits the partitions that have new data into instances and takes a task slot on a node for each. Returns false
     * when no slot is free, and the round is scheduled again later.
     */
    boolean allocateInstances() {
        Map<Integer, Long> beginOffsets = task.getPartitionIdToOffset();
        // A round after one that stopped with data left consumes every partition. The cached latest offsets only tell
        // which partitions had data when they were last refreshed, and under a continuous stream one that showed none
        // at that instant would wait a whole round more.
        List<Integer> partitions = task.isBehindSource() ? new ArrayList<>(beginOffsets.keySet())
                : job.getPartitionsWithNewData(beginOffsets);
        if (partitions.isEmpty()) {
            // the cached latest offsets moved after readyToExecute saw new data; let every partition look for it
            partitions = new ArrayList<>(beginOffsets.keySet());
        }
        Set<Long> eligibleNodeIds = getEligibleNodeIds();
        CoordinatedRoundState state = job.getCoordinatedRoundState();
        int parallelism = state.nextRoundParallelism(job.getCoordinatedInitialParallelism(),
                job.getCoordinatedMaxParallelism(eligibleNodeIds.size()), beginOffsets.size());

        // A partition belongs to the group of its position among the task's partitions modulo the parallelism. It
        // stays in its group, and so on the group's node, as long as the parallelism does not change.
        List<Integer> allPartitions = new ArrayList<>(beginOffsets.keySet());
        Collections.sort(allPartitions);
        Map<Integer, Integer> positions = new HashMap<>();
        for (int i = 0; i < allPartitions.size(); i++) {
            positions.put(allPartitions.get(i), i);
        }
        TreeMap<Integer, Map<Integer, Long>> groups = new TreeMap<>();
        for (int partition : partitions) {
            groups.computeIfAbsent(positions.get(partition) % parallelism, k -> new TreeMap<>())
                    .put(partition, beginOffsets.get(partition));
        }
        List<Integer> groupIds = new ArrayList<>(groups.keySet());
        List<Long> preferredNodeIds = new ArrayList<>();
        for (int group : groupIds) {
            Long nodeId = state.getGroupNode(group);
            preferredNodeIds.add(nodeId == null ? -1L : nodeId);
        }
        List<Long> nodeIds = routineLoadMgr.takeNodeSlots(task.getWarehouseId(), task.getJobId(), preferredNodeIds,
                eligibleNodeIds);
        List<Map<Integer, Long>> unplacedGroups = new ArrayList<>();
        for (int i = 0; i < groupIds.size(); i++) {
            if (nodeIds.get(i) == -1L) {
                unplacedGroups.add(groups.get(groupIds.get(i)));
            } else {
                instances.add(Pair.create(nodeIds.get(i), groups.get(groupIds.get(i))));
                state.setGroupNode(groupIds.get(i), nodeIds.get(i));
            }
        }
        if (instances.isEmpty()) {
            return false;
        }
        slotsTaken = true;
        job.markCoordinatedRoundStarted();
        // the groups that found no free slot join the instances that did
        for (int i = 0; i < unplacedGroups.size(); i++) {
            instances.get(i % instances.size()).second.putAll(unplacedGroups.get(i));
        }
        List<Long> instanceNodeIds = new ArrayList<>();
        for (Pair<Long, Map<Integer, Long>> instance : instances) {
            instanceNodeIds.add(instance.first);
        }
        task.setInstanceNodeIds(instanceNodeIds);
        return true;
    }

    // Releases the task slots of the instances; called once they finished, or when the round does not run.
    void releaseInstances() {
        if (!slotsTaken) {
            return;
        }
        slotsTaken = false;
        for (Pair<Long, Map<Integer, Long>> instance : instances) {
            routineLoadMgr.releaseBeTaskSlot(task.getWarehouseId(), task.getJobId(), instance.first);
        }
        // a scheduler waiting for a free slot takes them now rather than when its wait ends
        GlobalStateMgr.getCurrentState().getRoutineLoadTaskScheduler().onSlotsFreed();
    }

    int getInstanceNum() {
        return instances.size();
    }

    /**
     * Plans the round. It must run after the round's transaction began, so that a schema change, rollup or online
     * optimize that started earlier covers the round (the watershed protocol), and so the plan is not reused across
     * rounds. Returns false when planning fails; the round then runs in the classic way.
     */
    boolean plan() {
        txnBeginMs = System.currentTimeMillis();
        try {
            db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(job.getDbId());
            if (db == null) {
                throw new MetaNotFoundException("database " + job.getDbId() + " does not exist");
            }
            Table destTable = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), job.getTableId());
            if (!(destTable instanceof OlapTable)) {
                throw new MetaNotFoundException("table " + job.getTableId() + " does not exist");
            }
            table = (OlapTable) destTable;
            loadId = new TUniqueId(task.getId().getMostSignificantBits(), task.getId().getLeastSignificantBits());
            StreamLoadInfo info = StreamLoadInfo.fromRoutineLoadJob(job);
            info.setTxnId(task.getTxnId());
            // the CN group the instances were placed in, see getEligibleNodeIds
            info.setComputeResource(task.getComputeResource());
            ConnectContext context = createConnectContext(info);

            Locker locker = new Locker();
            locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(table.getId()), LockType.READ);
            try (var scope = context.bindScope()) {
                // Under the ingestion slowdown the rounds are as short as their commits need and follow one another
                // at once; otherwise a caught-up job consumes about as long as a window's data takes.
                CoordinatedRoundState state = job.getCoordinatedRoundState();
                double slowdownFactor = state.rememberSlowdownFactor(
                        getSlowdownFactor(state.getWrittenPartitionIds()), System.currentTimeMillis());
                List<Set<Integer>> groups = new ArrayList<>();
                for (Pair<Long, Map<Integer, Long>> instance : instances) {
                    groups.add(instance.second.keySet());
                }
                long sizedMs = slowdownFactor > 0
                        ? roundConsumeMs(job.getMaxConsumeDurationMs(), task.getTimeoutMs(), slowdownFactor)
                        : state.drainConsumeMs(job.getMaxConsumeDurationMs(), groups,
                                task.getPartitionIdToOffset().size());
                // after rounds that ran out of time, shorter still until rounds commit again
                long consumeMs = state.consumeMsAfterTimeouts(sizedMs, job.getMaxConsumeDurationMs());
                task.setRoundConsumeMs(consumeMs);
                // a round cut short after a timeout is no short round of a caught-up job
                task.setRoundDrainSized(slowdownFactor <= 0 && sizedMs < job.getMaxConsumeDurationMs()
                        && consumeMs == sizedMs);
                List<Pair<Long, TKafkaScanRange>> scanRanges = buildScanRanges(consumeMs);
                // The coordinator reports the progress of the load to the LoadMgr job of the load job id: the routine
                // load job's id is none, as both come from the same id sequence, while a txn id, from another
                // sequence, may be one.
                LoadPlanner planner = new LoadPlanner(job.getId(), loadId, task.getTxnId(), db.getId(),
                        db.getFullName(), table, info.isStrictMode(), info.getTimezone(), info.isPartialUpdate(),
                        context, null, info.getLoadMemLimit(), info.getExecMemLimit(), info.getNegative(),
                        scanRanges.size(), info.getColumnExprDescs(), info, task.getLabel(), info.getTimeout());
                planner.setPartialUpdateMode(info.getPartialUpdateMode());
                planner.setKafkaScanRanges(scanRanges);
                planner.plan();
                coordinator = job.getCoordinatorFactory().createStreamLoadScheduler(planner);
            } finally {
                locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(table.getId()), LockType.READ);
            }
            coordinator.setLoadJobType(TLoadJobType.ROUTINE_LOAD);
            if (coordinator instanceof DefaultCoordinator) {
                // the load options the job spec does not take from the planner
                TQueryOptions queryOptions = ((DefaultCoordinator) coordinator).getJobSpec().getQueryOptions();
                queryOptions.setLoad_transmission_compression_type(info.getTransmisionCompressionType());
                queryOptions.setLog_rejected_record_num(info.getLogRejectedRecordNum());
                // The instances of a round on a node share its query's memory there, while each classic task runs a
                // query of its own: the round gets exec_mem_limit for each instance on its busiest node.
                if (info.getExecMemLimit() > 0) {
                    queryOptions.setQuery_mem_limit(roundQueryMemLimit(info.getExecMemLimit(), instances));
                }
            }
            return true;
        } catch (Exception e) {
            LOG.warn("failed to plan the round of routine load job {} as coordinated, run it in the classic way, "
                    + "label: {}", job.getName(), task.getLabel(), e);
            coordinator = null;
            return false;
        }
    }

    // execMemLimit for each instance on the node that runs the most of them
    static long roundQueryMemLimit(long execMemLimit, List<Pair<Long, Map<Integer, Long>>> instances) {
        Map<Long, Integer> instancesOfNode = new HashMap<>();
        int most = 1;
        for (Pair<Long, Map<Integer, Long>> instance : instances) {
            most = Math.max(most, instancesOfNode.merge(instance.first, 1, Integer::sum));
        }
        return execMemLimit > Long.MAX_VALUE / most ? Long.MAX_VALUE : execMemLimit * most;
    }

    private List<Pair<Long, TKafkaScanRange>> buildScanRanges(long consumeMs) throws StarRocksException {
        ImmutableMap<String, String> properties = job.snapshotConvertedCustomProperties();
        source = new ConsumerGroupOffsetCommitter.Source(job.getBrokerList(), job.getTopic(), properties);
        Set<RoutineLoadMetadata.StreamMetaKind> metaKinds = RoutineLoadMetadata.collectStreamMetaKinds(
                job.getMetadata(), job.getDataSourceTypeName());
        List<Pair<Long, TKafkaScanRange>> scanRanges = new ArrayList<>();
        for (Pair<Long, Map<Integer, Long>> instance : instances) {
            TKafkaScanRange scanRange = new TKafkaScanRange();
            scanRange.setJob_id(job.getId());
            scanRange.setBrokers(source.brokerList());
            scanRange.setTopic(source.topic());
            scanRange.setPartition_begin_offset(new HashMap<>(instance.second));
            scanRange.setProperties(new HashMap<>(properties));
            scanRange.setMax_consume_ms(consumeMs);
            scanRange.setMax_consume_bytes(Config.max_routine_load_batch_size);
            scanRange.setIdle_end_ms(Math.min(MAX_IDLE_END_MS, job.getLoadIntervalMs()));
            scanRange.setNeed_source_metadata(!metaKinds.isEmpty());
            scanRange.setNeed_message_key(metaKinds.contains(RoutineLoadMetadata.StreamMetaKind.KEY));
            scanRange.setNeed_message_headers(metaKinds.contains(RoutineLoadMetadata.StreamMetaKind.HEADERS));
            scanRanges.add(Pair.create(instance.first, scanRange));
        }
        return scanRanges;
    }

    /**
     * Returns how long a round consumes: the job's max_consume_duration, but while commits into the target table are
     * delayed by the ingestion slowdown, each by its write time times {@code slowdownFactor}, short enough that the
     * round still commits well within its timeout.
     */
    @VisibleForTesting
    static long roundConsumeMs(long maxConsumeMs, long timeoutMs, double slowdownFactor) {
        if (slowdownFactor <= 0) {
            return maxConsumeMs;
        }
        long fitMs = (long) (timeoutMs * SLOWDOWN_TIMEOUT_SHARE / (1 + slowdownFactor));
        return Math.min(maxConsumeMs, Math.max(fitMs, MIN_SLOWDOWN_CONSUME_MS));
    }

    // Remembers the slowdown factor at the commit of the round, from the partitions its txn wrote, which the rounds
    // after it size themselves by; for a round that did not commit, from those the last committed round wrote.
    private void rememberSlowdownFactor(long txnId, boolean committed) {
        if (!table.isCloudNativeTableOrMaterializedView()) {
            return;
        }
        CoordinatedRoundState state = job.getCoordinatedRoundState();
        Set<Long> partitionIds = committed ? getWrittenPartitionIds(txnId) : Set.of();
        if (partitionIds.isEmpty()) {
            partitionIds = state.getWrittenPartitionIds();
        } else {
            state.setWrittenPartitionIds(partitionIds);
        }
        if (!partitionIds.isEmpty()) {
            state.rememberSlowdownFactor(getSlowdownFactor(partitionIds), System.currentTimeMillis());
        }
    }

    // the physical partitions the committed txn of the round wrote, as the commit rate limiter checks them
    private Set<Long> getWrittenPartitionIds(long txnId) {
        TransactionState txnState = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                .getTransactionState(db.getId(), txnId);
        TableCommitInfo tableCommitInfo = txnState == null ? null : txnState.getTableCommitInfo(table.getId());
        if (tableCommitInfo == null || tableCommitInfo.getIdToPartitionCommitInfo() == null) {
            return Set.of();
        }
        Set<Long> partitionIds = new HashSet<>();
        for (PartitionCommitInfo partitionCommitInfo : tableCommitInfo.getIdToPartitionCommitInfo().values()) {
            partitionIds.add(partitionCommitInfo.getPhysicalPartitionId());
        }
        return partitionIds;
    }

    /**
     * The factor the ingestion slowdown delays a commit into the target table by, from the highest compaction score of
     * the given physical partitions: a commit is delayed by the scores of the partitions it writes
     * (LakeTableTxnStateListener.preCommit). Until a round of the job committed, the partitions the rounds write are not
     * known and all of the table's count, which needs the table locked. 0 for a table that is not cloud native, and
     * while the slowdown delays no commit.
     */
    private double getSlowdownFactor(Set<Long> partitionIds) {
        if (!table.isCloudNativeTableOrMaterializedView() || !CommitRateLimiter.slowdownDelaysCommits()) {
            return 0;
        }
        Set<Long> scoredPartitionIds = partitionIds;
        if (scoredPartitionIds.isEmpty()) {
            scoredPartitionIds = new HashSet<>();
            for (PhysicalPartition partition : table.getPhysicalPartitions()) {
                scoredPartitionIds.add(partition.getId());
            }
        }
        CompactionMgr compactionMgr = GlobalStateMgr.getCurrentState().getCompactionMgr();
        double maxScore = 0;
        for (long partitionId : scoredPartitionIds) {
            PartitionStatistics statistics = compactionMgr.getStatistics(
                    new PartitionIdentifier(db.getId(), table.getId(), partitionId));
            Quantiles score = statistics == null ? null : statistics.getCompactionScore();
            if (score != null) {
                maxScore = Math.max(maxScore, score.getMax());
            }
        }
        return CommitRateLimiter.commitDelayFactor(maxScore);
    }

    // The context the planner and the coordinator read. It runs in the job's warehouse, on the CN group the instances
    // were placed in: the query queue admits the round by the warehouse of the context, and the sink's parallelism
    // follows it. A table that collects load profiles collects one at most every load_profile_collect_interval_second,
    // as the classic tasks do, so that frequent rounds do not each do so.
    private ConnectContext createConnectContext(StreamLoadInfo info) {
        ConnectContext context = Load.createLoadConnectContext(db.getFullName());
        // The warehouse goes first: setting it replaces the session variables, and a compute resource of another
        // warehouse than the context's would be acquired anew.
        ComputeResource computeResource = task.getComputeResource();
        if (RunMode.isSharedDataMode()) {
            context.setCurrentWarehouseId(computeResource.getWarehouseId());
        }
        context.setCurrentComputeResource(computeResource);
        context.getSessionVariable().setTimeZone(info.getTimezone());
        boolean enableProfile = table.enableLoadProfile();
        if (Config.load_profile_collect_interval_second > 0
                && System.currentTimeMillis() - table.getLastCollectProfileTime()
                        < Config.load_profile_collect_interval_second * 1000) {
            enableProfile = false;
        }
        if (enableProfile) {
            context.getSessionVariable().setEnableProfile(true);
            context.getSessionVariable().setBigQueryProfileThreshold(
                    Config.stream_load_profile_collect_threshold_second + "s");
            context.getSessionVariable().setRuntimeProfileReportInterval(-1);
            table.updateLastCollectProfileTime();
        }
        return context;
    }

    /**
     * Runs the planned round and commits or aborts its transaction. The instances' task slots and the round's query queue
     * slot are released as soon as the instances finish, before the commit. Once the round's data is written, the next
     * round starts from where it stopped and consumes while this one commits, which may wait for the ingestion slowdown
     * of the target table and for the round before it: the rounds commit in their order. A round that waits for the
     * round before it returns, and its commit runs once that round is done, see commitAfterPreviousRound.
     */
    void execute() {
        long txnId = task.getTxnId();
        String abortReason = null;
        // whether the round ran out of time, which backs off less (CoordinatedRoundState.onRoundFailed)
        boolean timedOut = false;
        TRLTaskTxnCommitAttachment attachment = null;
        List<TabletCommitInfo> commitInfos = Collections.emptyList();
        List<TabletFailInfo> failInfos = Collections.emptyList();
        long startMs = System.currentTimeMillis();
        long finishMs = startMs;
        try {
            registerStreamLoadTask();
            task.setCoordinator(coordinator);
            task.setExecuteStartTimeMs(startMs);
            task.setRoundStartMs(startMs);
            task.setMsg("round submitted to execute on nodes " + task.getInstanceNodeIds(), false);
            QeProcessorImpl.INSTANCE.registerQuery(loadId, coordinator);
            if (task.isRoundDoomed()) {
                abortReason = PREVIOUS_ROUND_ABORTED;
            } else {
                coordinator.exec();
                if (!coordinator.join(toJoinTimeoutSeconds(getLeftTimeMs()))) {
                    coordinator.cancel("routine load round timed out");
                    abortReason = "routine load round did not finish in " + task.getTimeoutMs() / 1000 + "s";
                    timedOut = true;
                } else if (task.isRoundDoomed()) {
                    abortReason = PREVIOUS_ROUND_ABORTED;
                } else {
                    finishMs = System.currentTimeMillis();
                    Status status = coordinator.getExecStatus();
                    if (!status.ok()) {
                        abortReason = status.getErrorMsg();
                        timedOut = isTimeoutError(status);
                    } else {
                        commitInfos = TabletCommitInfo.fromThrift(coordinator.getCommitInfos());
                        failInfos = TabletFailInfo.fromThrift(coordinator.getFailInfos());
                        attachment = buildAttachment(startMs);
                        abortReason = checkLoadedData(attachment);
                    }
                }
            }
        } catch (Exception e) {
            abortReason = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
            LOG.warn("routine load round failed, job: {}, label: {}", job.getName(), task.getLabel(), e);
        } finally {
            releaseInstances();
            // The query queue slot of the round goes back now too, rather than when its query is unregistered: the
            // commit unregisters it under the table's lock, where giving the slot back is an RPC to the leader, and may
            // first wait for the ingestion slowdown.
            try {
                coordinator.onReleaseSlots();
            } catch (Exception e) {
                LOG.warn("failed to give back the query queue slot of routine load round {}", DebugUtil.printId(loadId),
                        e);
            }
            task.setCoordinator(null);
        }
        WrittenRound written = new WrittenRound(abortReason, timedOut, attachment, commitInfos, failInfos, startMs,
                finishMs);
        try {
            if (abortReason != null && commitInfos.isEmpty()) {
                // What the instances that finished reported they wrote, as after a timeout: the abort has their nodes
                // delete it, as the rollback of a classic task does.
                written.commitInfos = Coordinator.getCommitInfos(coordinator);
                written.failInfos = Coordinator.getFailInfos(coordinator);
            }
            keepWrittenTabletsOnTxn(txnId, written.commitInfos);
            if (abortReason == null) {
                Map<Integer, Long> consumedOffsets = attachment.getKafkaRLTaskProgress().getPartitionCmtOffset();
                markWritten(txnId, startMs, finishMs);
                written.consumedRows = measurePace(consumedOffsets, attachment.getReceivedBytes(), startMs, finishMs);
                // What the source holds beyond the round is asked now, while the round commits: waiting for the call
                // would delay the commit, and once the round committed, the source would also hold what arrived during
                // the commit.
                written.latestOffsets = queryLatestOffsets(consumedOffsets);
                job.onCoordinatedRoundWritten(task, nextOffsets(consumedOffsets));
                CompletableFuture<Boolean> previous = task.getPreviousRoundCommitted();
                if (previous != null && !previous.isDone()) {
                    commitAfterPreviousRound(written, previous);
                    return;
                }
            }
        } catch (Exception e) {
            // the round aborts its txn now rather than leave it to time out
            LOG.warn("routine load round failed, job: {}, label: {}", job.getName(), task.getLabel(), e);
            if (written.abortReason == null) {
                written.abortReason = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
            }
        }
        finish(written);
    }

    // what the instances of a round wrote, which its commit or abort needs, perhaps on another thread
    private static final class WrittenRound {
        private String abortReason;
        private boolean timedOut;
        private final TRLTaskTxnCommitAttachment attachment;
        private List<TabletCommitInfo> commitInfos;
        private List<TabletFailInfo> failInfos;
        private final long startMs;
        private final long finishMs;
        private long consumedRows = 0;
        private CompletableFuture<Map<Integer, Long>> latestOffsets = null;

        private WrittenRound(String abortReason, boolean timedOut, TRLTaskTxnCommitAttachment attachment,
                             List<TabletCommitInfo> commitInfos, List<TabletFailInfo> failInfos, long startMs,
                             long finishMs) {
            this.abortReason = abortReason;
            this.timedOut = timedOut;
            this.attachment = attachment;
            this.commitInfos = commitInfos;
            this.failInfos = failInfos;
            this.startMs = startMs;
            this.finishMs = finishMs;
        }
    }

    /**
     * Leaves the commit of the written round until the round before it committed or aborted: the rounds commit in their
     * order. Waiting for it would hold a thread of the scheduler's pool for every round of the job that waits, as many
     * as may wait to commit while commits are slow, as under the ingestion slowdown. The commit runs on that pool once
     * the round before it is done, or once this round's txn has no time left for it.
     */
    private void commitAfterPreviousRound(WrittenRound written, CompletableFuture<Boolean> previous) {
        previous.copy().orTimeout(Math.max(getLeftTimeMs(), 1), TimeUnit.MILLISECONDS).whenComplete((done, error) -> {
            if (error != null) {
                // the round before it is still not committed when this one's transaction times out
                written.abortReason = PREVIOUS_ROUND_NOT_COMMITTED_IN_TIME;
                written.timedOut = true;
            }
            // runs on the thread that completed the round before it, which may hold its job's lock: the commit goes on
            // the scheduler's pool
            if (!GlobalStateMgr.getCurrentState().getRoutineLoadTaskScheduler().tryExecute(() -> finish(written))) {
                // The scheduler stopped, as after a demotion, which can no longer commit or abort the round: its
                // transaction is left to time out. This runs on the thread that stopped the job, under the job's lock, or
                // on the timer of orTimeout, so the query, which may give its query queue slot back by an RPC to the
                // leader, is unregistered on another thread.
                LOG.info("routine load round left to time out, job: {}, task: {}, txn: {}", job.getName(),
                        DebugUtil.printId(task.getId()), task.getTxnId());
                CompletableFuture.runAsync(() -> QeProcessorImpl.INSTANCE.unregisterQuery(loadId))
                        .whenComplete((ignored, unregisterError) -> {
                            if (unregisterError != null) {
                                LOG.warn("failed to unregister the routine load round {}", DebugUtil.printId(loadId),
                                        unregisterError);
                            }
                        });
            }
        });
    }

    // Commits the written round once it may, or aborts it.
    private void finish(WrittenRound written) {
        long txnId = task.getTxnId();
        TRLTaskTxnCommitAttachment attachment = written.attachment;
        boolean committed = false;
        try {
            if (written.abortReason == null) {
                written.abortReason = previousRoundAbortReason();
            }
            if (written.abortReason == null) {
                RLTaskTxnCommitAttachment commitAttachment = new RLTaskTxnCommitAttachment(attachment);
                // The load task of the round, which information_schema.loads lists, gets the rows, bytes and tracking
                // URL of the round, as FrontendServiceImpl gives them to the load task of a task that a BE commits.
                GlobalStateMgr.getCurrentState().getStreamLoadMgr().setSyncStreamLoadState(txnId, commitAttachment, "");
                written.abortReason = commit(txnId, written.commitInfos, written.failInfos, commitAttachment);
                committed = written.abortReason == null;
                // The slowdown seen at the commit sizes the next rounds too: it may have grown since this one planned.
                rememberSlowdownFactor(txnId, committed);
                if (committed) {
                    Map<Integer, Long> consumedOffsets = attachment.getKafkaRLTaskProgress().getPartitionCmtOffset();
                    assessCatchUp(consumedOffsets, written.consumedRows, written.finishMs - written.startMs,
                            written.latestOffsets);
                    job.onCoordinatedRoundPaced(task, written.finishMs);
                    commitConsumerGroupOffsets(consumedOffsets);
                    return;
                }
            }
            task.setRoundTimedOut(written.timedOut);
            abort(txnId, written.abortReason, attachment, written.commitInfos, written.failInfos);
        } catch (Exception e) {
            if (committed) {
                LOG.warn("routine load round failed after it committed, job: {}, label: {}", job.getName(),
                        task.getLabel(), e);
            } else {
                // the round aborts its txn now rather than leave it to time out
                LOG.warn("routine load round failed, job: {}, label: {}", job.getName(), task.getLabel(), e);
                if (written.abortReason == null) {
                    written.abortReason = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
                }
                task.setRoundTimedOut(written.timedOut);
                abort(txnId, written.abortReason, attachment, written.commitInfos, written.failInfos);
            }
        } finally {
            // the stream load task of the round unregisters it on commit or abort; this covers a round that
            // reached neither
            QeProcessorImpl.INSTANCE.unregisterQuery(loadId);
        }
    }

    /**
     * Keeps the tablets the round wrote on its transaction until it commits or aborts. An abort that passes no tablets,
     * as by the transaction manager when the transaction times out, then still has their nodes delete what the round
     * wrote in shared-data mode: the abort takes the tablets the transaction keeps. The round's own abort passes them
     * too, but a transaction that times out before it, as while the round waits for the round before it to commit,
     * cannot be aborted again. A transaction no longer in PREPARE is left alone: its commit or abort happened.
     */
    private void keepWrittenTabletsOnTxn(long txnId, List<TabletCommitInfo> commitInfos) {
        if (commitInfos.isEmpty()) {
            return;
        }
        TransactionState state = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                .getTransactionState(job.getDbId(), txnId);
        if (state == null) {
            return;
        }
        // the lock an abort holds while it copies the transaction it aborts
        state.writeLock();
        try {
            if (state.getTransactionStatus() == TransactionStatus.PREPARE) {
                state.setTabletCommitInfos(commitInfos);
            }
        } finally {
            state.writeUnlock();
        }
    }

    // The ingestion slowdown delays a commit by the time the load wrote: that of the instances, not the time this
    // round may wait for the round before it to commit.
    private void markWritten(long txnId, long startMs, long finishMs) {
        TransactionState state = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                .getTransactionState(job.getDbId(), txnId);
        if (state != null && state.getWriteEndTimeMs() < 0) {
            state.setWriteEndTimeMs(finishMs);
            state.setWriteDurationMs(Math.max(0, finishMs - startMs));
        }
    }

    // the offsets the next round consumes from: the next one after the last consumed of each partition of the round
    private static Map<Integer, Long> nextOffsets(Map<Integer, Long> consumedOffsets) {
        Map<Integer, Long> next = new HashMap<>();
        for (Map.Entry<Integer, Long> entry : consumedOffsets.entrySet()) {
            next.put(entry.getKey(), entry.getValue() + 1);
        }
        return next;
    }

    /**
     * Records the rows and bytes per second that arrived for this round, whose instances consumed from startMs to
     * finishMs, once its data is written, and returns the rows it consumed. Whether the job caught up with its source
     * follows after the commit (assessCatchUp); until then a round that ended with every partition at its end caught
     * up, and a round that consumed only about as long as a window's data takes is taken as caught up, so that the next
     * round follows a window after it; whether another round caught up is not known yet.
     */
    private long measurePace(Map<Integer, Long> consumedOffsets, long receivedBytes, long startMs, long finishMs) {
        long consumedRows = 0;
        Map<Integer, Long> partitionRows = new HashMap<>();
        for (Pair<Long, Map<Integer, Long>> instance : instances) {
            for (Map.Entry<Integer, Long> begin : instance.second.entrySet()) {
                long rows = Math.max(0, consumedOffsets.get(begin.getKey()) + 1 - begin.getValue());
                partitionRows.put(begin.getKey(), rows);
                consumedRows += rows;
            }
        }
        job.getCoordinatedRoundState().onRoundPartitionRows(partitionRows);
        // What the round consumed arrived since the round before it stopped consuming, when that was recently: a round
        // that consumed a window's backlog in a moment consumed faster than it arrived.
        CoordinatedRoundState state = job.getCoordinatedRoundState();
        long consumeMs = finishMs - startMs;
        long sinceLastMs = finishMs - state.getLastConsumeEndMs();
        long spanMs = state.getLastConsumeEndMs() > 0 && sinceLastMs > consumeMs
                && sinceLastMs < 4 * job.getMaxConsumeDurationMs() ? sinceLastMs : consumeMs;
        double seconds = Math.max(1, spanMs) / 1000.0;
        task.setRoundRates(consumedRows / seconds, receivedBytes / seconds);
        task.setFarBehindAfterRound(false);
        task.setCaughtUpAfterRound(task.isRoundReachedEnd() || task.isRoundDrainSized() ? Boolean.TRUE : null);
        state.onRoundPace(task.getCaughtUpAfterRound(), task.getRoundRowsPerSecond(), task.getRoundBytesPerSecond(),
                finishMs);
        return consumedRows;
    }

    /**
     * Tells whether the job caught up with its source after this round, or null when the source cannot be asked: a
     * round that ended with every partition at its end did; one that ran to its consume time or size limit did when
     * what the source holds beyond it would take the round's own rate only a moment to consume (see
     * CAUGHT_UP_SLACK_MS), and is far behind when the source holds more beyond it than it consumed. Under a continuous
     * stream some partition has always just received a message when a round stops, so the scan ranges cannot tell.
     * Also refreshes the cached latest offsets of the job.
     */
    private void assessCatchUp(Map<Integer, Long> consumedOffsets, long consumedRows, long consumeMs,
                               CompletableFuture<Map<Integer, Long>> latestOffsetsQuery) {
        if (task.isRoundReachedEnd()) {
            task.setCaughtUpAfterRound(true);
            return;
        }
        if (latestOffsetsQuery == null) {
            // the query of an earlier round of the job still runs, see queryLatestOffsets
            task.setCaughtUpAfterRound(null);
            return;
        }
        Map<Integer, Long> latestOffsets;
        try {
            latestOffsets = latestOffsetsQuery.get(2L * Config.routine_load_kafka_timeout_second, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            task.setCaughtUpAfterRound(null);
            return;
        } catch (Exception e) {
            LOG.warn("failed to get the latest offsets after the round of routine load job {}", job.getName(), e);
            task.setCaughtUpAfterRound(null);
            return;
        }
        for (Map.Entry<Integer, Long> entry : latestOffsets.entrySet()) {
            job.setPartitionOffset(entry.getKey(), entry.getValue());
        }
        long leftRows = 0;
        for (Pair<Long, Map<Integer, Long>> instance : instances) {
            for (int partition : instance.second.keySet()) {
                Long latest = latestOffsets.get(partition);
                if (latest != null) {
                    leftRows += Math.max(0, latest - (consumedOffsets.get(partition) + 1));
                }
            }
        }
        task.setCaughtUpAfterRound(isCaughtUp(consumedRows, leftRows, consumeMs));
        task.setFarBehindAfterRound(leftRows > 0 && leftRows >= consumedRows);
    }

    // Asks the source the round consumed for the latest offsets of the round's partitions, on the scheduler's threads;
    // see assessCatchUp. Not when every partition was at its end, nor while the query of an earlier round of the job
    // still runs: with a slow source, a query for every round would hold a thread for every round.
    private CompletableFuture<Map<Integer, Long>> queryLatestOffsets(Map<Integer, Long> consumedOffsets) {
        if (task.isRoundReachedEnd() || !job.tryStartLatestOffsetsQuery()) {
            return null;
        }
        List<Integer> partitions = new ArrayList<>(consumedOffsets.keySet());
        ConsumerGroupOffsetCommitter.Source querySource = source;
        // ends the query of the job once, either when it ran or when the scheduler did not run it
        AtomicBoolean queryEnded = new AtomicBoolean(false);
        Runnable endQuery = () -> {
            if (queryEnded.compareAndSet(false, true)) {
                job.endLatestOffsetsQuery();
            }
        };
        CompletableFuture<Map<Integer, Long>> query =
                GlobalStateMgr.getCurrentState().getRoutineLoadTaskScheduler().supplyAsync(() -> {
                    try {
                        return KafkaUtil.getLatestOffsets(querySource.brokerList(), querySource.topic(),
                                querySource.properties(), partitions, task.getComputeResource());
                    } catch (Exception e) {
                        throw new CompletionException(e);
                    } finally {
                        // before the round that waits for the query goes on, so that the round after it may query
                        endQuery.run();
                    }
                });
        if (query.isCompletedExceptionally()) {
            // the scheduler is stopped, as after a demotion, and did not run the query
            endQuery.run();
        }
        return query;
    }

    @VisibleForTesting
    static boolean isCaughtUp(long consumedRows, long leftRows, long consumeMs) {
        if (leftRows == 0) {
            return true;
        }
        if (consumedRows == 0) {
            return false;
        }
        double leftMs = (double) leftRows * Math.max(1, consumeMs) / consumedRows;
        return leftMs <= Math.max(CAUGHT_UP_SLACK_MS, consumeMs / 5.0);
    }

    /**
     * Whether a round failed for running out of time somewhere: a timeout status, or a call between the nodes that
     * timed out, such as the load sink's brpc call ("[E1008]Reached timeout=2500ms", half the load timeout) to a node
     * that writes slowly to the object storage, which reports the error as an internal one.
     */
    @VisibleForTesting
    static boolean isTimeoutError(Status status) {
        if (status.isTimeout()) {
            return true;
        }
        String message = status.getErrorMsg();
        if (message == null) {
            return false;
        }
        String lower = message.toLowerCase(Locale.ROOT);
        return lower.contains("timeout") || lower.contains("timed out");
    }

    // Why the round must abort, or null, once the round it started from, if any, committed or aborted.
    private String previousRoundAbortReason() {
        CompletableFuture<Boolean> previous = task.getPreviousRoundCommitted();
        if (previous != null && !Boolean.TRUE.equals(previous.getNow(false))) {
            return PREVIOUS_ROUND_ABORTED;
        }
        return task.isRoundDoomed() ? PREVIOUS_ROUND_ABORTED : null;
    }

    // Registers the round in StreamLoadMgr, from which information_schema.loads lists it as a classic task is. The round
    // has its plan, so it starts loading now, as a classic task does once it has its plan. Like that task, it is set up
    // before StreamLoadMgr has it: from then on a query may list it and an abort of its txn may finish it.
    private void registerStreamLoadTask() {
        StreamLoadMgr streamLoadManager = GlobalStateMgr.getCurrentState().getStreamLoadMgr();
        StreamLoadTask streamLoadTask = streamLoadManager.createLoadTaskWithoutLock(db, table, task.getLabel(), "", "",
                task.getTimeoutMs(), true, task.getComputeResource());
        streamLoadTask.setTxnId(task.getTxnId());
        streamLoadTask.setLabel(task.getLabel());
        streamLoadTask.setTUniqueId(loadId);
        streamLoadTask.setCoordinator(coordinator);
        streamLoadTask.markLoadingStarted();
        streamLoadManager.addLoadTask(streamLoadTask);
    }

    // the time left before the transaction of the round times out
    private long getLeftTimeMs() {
        return task.getTimeoutMs() - (System.currentTimeMillis() - txnBeginMs);
    }

    private static int toJoinTimeoutSeconds(long timeoutMs) {
        if (timeoutMs <= 0) {
            return 1;
        }
        long timeoutSeconds = (timeoutMs + 999) / 1000;
        return timeoutSeconds >= Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) timeoutSeconds;
    }

    /**
     * Builds the commit attachment from what the instances reported, as a BE does for a classic task, so the same
     * callbacks consume it: the offsets are the last consumed one of each partition, which the progress turns into
     * the next offset to consume.
     */
    private TRLTaskTxnCommitAttachment buildAttachment(long startMs) throws LoadException {
        TKafkaScanRangeReport report = coordinator.getKafkaScanRangeReport();
        Map<Integer, Long> consumedOffsets = new HashMap<>();
        Map<Integer, Long> consumedTimestamps = new HashMap<>();
        for (Pair<Long, Map<Integer, Long>> instance : instances) {
            for (int partition : instance.second.keySet()) {
                Long offset = report == null || !report.isSetPartition_cmt_offset() ? null
                        : report.getPartition_cmt_offset().get(partition);
                if (offset == null) {
                    throw new LoadException("node " + instance.first + " did not report the consumed offset of "
                            + "partition " + partition);
                }
                consumedOffsets.put(partition, offset);
                Long timestamp = report.isSetPartition_cmt_offset_timestamp()
                        ? report.getPartition_cmt_offset_timestamp().get(partition) : null;
                if (timestamp != null) {
                    consumedTimestamps.put(partition, timestamp);
                }
            }
        }
        // without the field, the cached latest offsets of the source alone tell whether the job is behind
        task.setRoundReachedEnd(report == null || !report.isSetReached_end() || report.isReached_end());
        TKafkaRLTaskProgress progress = new TKafkaRLTaskProgress();
        progress.setPartitionCmtOffset(consumedOffsets);
        progress.setPartitionCmtOffsetTimestamp(consumedTimestamps);

        Map<String, String> loadCounters = coordinator.getLoadCounters();
        TRLTaskTxnCommitAttachment attachment = newAttachment(progress);
        attachment.setLoadedRows(getCounter(loadCounters, LoadEtlTask.DPP_NORMAL_ALL));
        attachment.setFilteredRows(getCounter(loadCounters, LoadEtlTask.DPP_ABNORMAL_ALL));
        attachment.setUnselectedRows(getCounter(loadCounters, LoadJob.UNSELECTED_ROWS));
        attachment.setLoadedBytes(getCounter(loadCounters, LoadJob.LOADED_BYTES));
        attachment.setReceivedBytes(report.getReceived_bytes());
        attachment.setLoadCostMs(System.currentTimeMillis() - startMs);
        String trackingUrl = coordinator.getTrackingUrl();
        if (trackingUrl != null && !trackingUrl.isEmpty()) {
            attachment.setErrorLogUrl(trackingUrl);
        }
        return attachment;
    }

    private TRLTaskTxnCommitAttachment newAttachment(TKafkaRLTaskProgress progress) {
        TRLTaskTxnCommitAttachment attachment = new TRLTaskTxnCommitAttachment();
        attachment.setLoadSourceType(TLoadSourceType.KAFKA);
        attachment.setId(new TUniqueId(task.getId().getMostSignificantBits(), task.getId().getLeastSignificantBits()));
        attachment.setJobId(job.getId());
        attachment.setKafkaRLTaskProgress(progress);
        return attachment;
    }

    private static long getCounter(Map<String, String> loadCounters, String name) {
        String value = loadCounters == null ? null : loadCounters.get(name);
        return value == null ? 0 : Long.parseLong(value);
    }

    // Returns why the loaded data must not be committed, or null.
    private String checkLoadedData(TRLTaskTxnCommitAttachment attachment) {
        // the same check, and the same message, as a BE applies to a classic task
        long selectedRows = attachment.getLoadedRows() + attachment.getFilteredRows();
        if (selectedRows > 0 && (double) attachment.getFilteredRows() / selectedRows > job.getMaxFilterRatio()) {
            return TxnStatusChangeReason.FILTERED_ROWS.toString();
        }
        if (attachment.getLoadedRows() + attachment.getFilteredRows() + attachment.getUnselectedRows() > 0) {
            return null;
        }
        // An empty round still commits when an offset moved, such as over the control records of transactional
        // producers; otherwise there is nothing to commit.
        for (Pair<Long, Map<Integer, Long>> instance : instances) {
            for (Map.Entry<Integer, Long> entry : instance.second.entrySet()) {
                long consumed = attachment.getKafkaRLTaskProgress().getPartitionCmtOffset().get(entry.getKey());
                if (consumed != entry.getValue() - 1) {
                    return null;
                }
            }
        }
        return NO_DATA_CONSUMED;
    }

    /**
     * Returns null when the round committed, or why it did not. Under the ingestion slowdown of the target table the
     * commit waits for the time the slowdown allows it, which comes before the transaction times out unless the
     * slowdown grew a lot since the round was planned: the round's data is written, and failing it would only consume
     * and write it again, to wait again. The next round consumes meanwhile. The round runs on the scheduler's pool,
     * which a demotion stops with shutdownNow() and waits for, so the wait ends on the interrupt.
     */
    private String commit(long txnId, List<TabletCommitInfo> commitInfos, List<TabletFailInfo> failInfos,
                          RLTaskTxnCommitAttachment attachment) {
        long waitMs = Math.max(getLeftTimeMs(), 1);
        try {
            GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().retryCommitOnRateLimitExceededInterruptibly(
                    db, txnId, commitInfos, failInfos, attachment, waitMs);
            return null;
        } catch (CommitRateExceededException e) {
            return "the commit rate of the table is limited until " + e.getAllowCommitTime();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return COMMIT_WAIT_INTERRUPTED;
        } catch (Exception e) {
            LOG.warn("failed to commit routine load round, job: {}, label: {}", job.getName(), task.getLabel(), e);
            return "failed to commit: " + e.getMessage();
        }
    }

    // Aborts the round's txn. The tablets the round wrote let their nodes delete what it wrote in shared-data mode;
    // without them the nodes only cancel the load.
    private void abort(long txnId, String reason, TRLTaskTxnCommitAttachment attachment,
                       List<TabletCommitInfo> commitInfos, List<TabletFailInfo> failInfos) {
        if (attachment == null) {
            // the callbacks expect the Kafka progress of the round, which stays where it was
            TKafkaRLTaskProgress progress = new TKafkaRLTaskProgress(new HashMap<>());
            progress.setPartitionCmtOffsetTimestamp(new HashMap<>());
            attachment = newAttachment(progress);
        }
        for (String error : NON_RETRYABLE_LOAD_ERRORS) {
            if (reason.contains(error)) {
                attachment.setNonRetryable(true);
                break;
            }
        }
        try {
            RLTaskTxnCommitAttachment abortAttachment = new RLTaskTxnCommitAttachment(attachment);
            GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().abortTransaction(job.getDbId(), txnId, reason,
                    commitInfos, failInfos, abortAttachment);
            // as FrontendServiceImpl does on the rollback of a task that a BE commits
            GlobalStateMgr.getCurrentState().getStreamLoadMgr().setSyncStreamLoadState(txnId, abortAttachment, reason);
        } catch (Exception e) {
            // the transaction manager aborts it once it times out
            LOG.warn("failed to abort routine load round, job: {}, label: {}, txn: {}, reason: {}",
                    job.getName(), task.getLabel(), txnId, reason, e);
        }
        if (!NO_DATA_CONSUMED.equals(reason)) {
            LOG.info("routine load round aborted, job: {}, task: {}, txn: {}, reason: {}", job.getName(),
                    DebugUtil.printId(task.getId()), txnId, reason);
        }
    }

    // Hands the consumer group offsets of the committed round, which tools that monitor the lag of the group read, to
    // the job's committer, which commits them to the source the round consumed, see ConsumerGroupOffsetCommitter.
    private void commitConsumerGroupOffsets(Map<Integer, Long> consumedOffsets) {
        Map<Integer, Long> movedOffsets = new HashMap<>();
        for (Pair<Long, Map<Integer, Long>> instance : instances) {
            for (Map.Entry<Integer, Long> entry : instance.second.entrySet()) {
                long consumed = consumedOffsets.get(entry.getKey());
                if (consumed >= entry.getValue()) {
                    movedOffsets.put(entry.getKey(), consumed);
                }
            }
        }
        if (movedOffsets.isEmpty()) {
            return;
        }
        // an instance node most likely pools a consumer of the job
        job.getConsumerGroupOffsetCommitter().offer(job.getName(), source, task.getTxnId(), movedOffsets,
                instances.get(0).first, task.getComputeResource());
    }
}
