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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/master/ReportHandler.java

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.leader;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.HashBasedTable;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ListMultimap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Queues;
import com.google.common.collect.Sets;
import com.google.common.collect.Table;
import com.starrocks.binlog.BinlogConfig;
import com.starrocks.catalog.ColocateTableIndex;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.DiskInfo;
import com.starrocks.catalog.FlatJsonConfig;
import com.starrocks.catalog.LocalTablet;
import com.starrocks.catalog.LocalTablet.TabletHealthStatus;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.MaterializedIndex.IndexState;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.Replica;
import com.starrocks.catalog.Replica.ReplicaState;
import com.starrocks.catalog.SchemaInfo;
import com.starrocks.catalog.Tablet;
import com.starrocks.catalog.TabletInvertedIndex;
import com.starrocks.catalog.TabletMeta;
import com.starrocks.clone.TabletChecker;
import com.starrocks.clone.TabletSchedCtx;
import com.starrocks.common.CloseableLock;
import com.starrocks.common.Config;
import com.starrocks.common.FeConstants;
import com.starrocks.common.InternalErrorCode;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.Pair;
import com.starrocks.common.util.LeaderDaemon;
import com.starrocks.common.util.NetUtils;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.datacache.DataCacheMetrics;
import com.starrocks.memory.MemoryTrackable;
import com.starrocks.memory.estimate.Estimator;
import com.starrocks.persist.BackendTabletsInfo;
import com.starrocks.persist.BatchDeleteReplicaInfo;
import com.starrocks.persist.ReplicaPersistInfo;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.system.Backend;
import com.starrocks.system.Backend.BackendStatus;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.task.AgentBatchTask;
import com.starrocks.task.AgentTask;
import com.starrocks.task.AgentTaskExecutor;
import com.starrocks.task.AgentTaskQueue;
import com.starrocks.task.ClearTransactionTask;
import com.starrocks.task.CreateReplicaTask;
import com.starrocks.task.CreateReplicaTask.RecoverySource;
import com.starrocks.task.DropReplicaTask;
import com.starrocks.task.LeaderTask;
import com.starrocks.task.PublishVersionTask;
import com.starrocks.task.StorageMediaMigrationTask;
import com.starrocks.task.TabletMetadataUpdateAgentTask;
import com.starrocks.task.TabletMetadataUpdateAgentTaskFactory;
import com.starrocks.task.UpdateSchemaTask;
import com.starrocks.thrift.TBackend;
import com.starrocks.thrift.TColumn;
import com.starrocks.thrift.TDataCacheMetrics;
import com.starrocks.thrift.TDisk;
import com.starrocks.thrift.TMasterResult;
import com.starrocks.thrift.TOlapTableColumnParam;
import com.starrocks.thrift.TPartitionVersionInfo;
import com.starrocks.thrift.TReportRequest;
import com.starrocks.thrift.TResourceUsage;
import com.starrocks.thrift.TStatus;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TStorageMedium;
import com.starrocks.thrift.TTablet;
import com.starrocks.thrift.TTabletInfo;
import com.starrocks.thrift.TTabletSchema;
import com.starrocks.thrift.TTabletType;
import com.starrocks.thrift.TTaskType;
import com.starrocks.thrift.TWorkGroup;
import com.starrocks.thrift.TWorkGroupOp;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.PartitionCommitInfo;
import com.starrocks.transaction.TableCommitInfo;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.TransactionStatus;
import com.starrocks.transaction.TransactionType;
import org.apache.commons.lang.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.thrift.TException;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Collectors;

public class ReportHandler extends LeaderDaemon implements MemoryTrackable {

    @Override
    public Map<String, Long> estimateCount() {
        try (CloseableLock ignored = CloseableLock.lock(lock.readLock())) {
            long count = 0;
            for (Map<Long, ReportTask> taskMap : pendingTaskMap.values()) {
                count += taskMap.size();
            }
            long queueSize = (long) reportQueue.size() + (long) resourceReportQueue.size();
            return ImmutableMap.of("PendingTask", count, "ReportQueue", queueSize);
        }
    }

    @Override
    public long estimateSize() {
        try (CloseableLock ignored = CloseableLock.lock(lock.readLock())) {
            long size = 0;
            for (Map<Long, ReportTask> taskMap : pendingTaskMap.values()) {
                size += Estimator.estimate(taskMap, 20);
            }
            return size;
        }
    }

    public enum ReportType {
        UNKNOWN_REPORT,
        TABLET_REPORT,
        DISK_REPORT,
        TASK_REPORT,
        RESOURCE_GROUP_REPORT,
        RESOURCE_USAGE_REPORT,
        DATACACHE_METRICS_REPORT
    }

    /**
     * If the time of report handling exceeds this limit, we will log it.
     */
    private static final long MAX_REPORT_HANDLING_TIME_LOGGING_THRESHOLD_MS = 3000;

    // Max time deleteFromMeta holds the table write lock before yielding it (release + re-acquire),
    // so a long delete walk does not block other operations on the same table. Non-final so tests
    // can force the periodic relock path.
    @VisibleForTesting
    protected static long maxDbWLockHoldingTimeMs = 1000L;

    private static final Logger LOG = LogManager.getLogger(ReportHandler.class);
    private static final Set<ReportType> RESOURCE_REPORT_TYPES =
            EnumSet.of(ReportType.RESOURCE_GROUP_REPORT, ReportType.RESOURCE_USAGE_REPORT);

    private final BlockingQueue<Pair<Long, ReportType>> reportQueue = Queues.newLinkedBlockingQueue();
    private final BlockingQueue<Pair<Long, ReportType>> resourceReportQueue = Queues.newLinkedBlockingQueue();

    private final Map<ReportType, Map<Long, ReportTask>> pendingTaskMap = Maps.newHashMap();

    private final ReadWriteLock lock = new ReentrantReadWriteLock();

    private final LeaderDaemon resourceReportDaemon = new ResourceReportDaemon();

    /**
     * Record the mapping of <tablet id, backend id> to the to be dropped time of tablet.
     * We will delay the drop of tablet based on configuration `tablet_report_drop_tablet_delay_sec`
     * if we don't find the meta of the tablet in FE.
     * <p>
     * There's no concurrency here since it will only be used by a single thread of ReportHandler, so
     * we don't need lock protection.
     * <p>
     * And because the tablet drop only relies on some runtime state, if the map is lost after restart,
     * the drop can retry. So we don't need to persist this map either.
     */
    private static final Table<Long, Long, Long> TABLET_TO_DROP_TIME = HashBasedTable.create();

    public ReportHandler() {
        super("report-handler", 0L);
        pendingTaskMap.put(ReportType.TABLET_REPORT, Maps.newHashMap());
        pendingTaskMap.put(ReportType.DISK_REPORT, Maps.newHashMap());
        pendingTaskMap.put(ReportType.TASK_REPORT, Maps.newHashMap());
        pendingTaskMap.put(ReportType.RESOURCE_GROUP_REPORT, Maps.newHashMap());
        pendingTaskMap.put(ReportType.RESOURCE_USAGE_REPORT, Maps.newHashMap());
        pendingTaskMap.put(ReportType.DATACACHE_METRICS_REPORT, Maps.newHashMap());
    }

    public TMasterResult handleReport(TReportRequest request) throws TException {
        // Inbound fence: reject if this FE is not (or is no longer) the active leader.
        // The IllegalStateException is translated to a NOT_MASTER status in FrontendServiceImpl.report.
        GlobalStateMgr.getCurrentState().captureLeaderLeaseOrThrow();

        TMasterResult result = new TMasterResult();
        TStatus tStatus = new TStatus(TStatusCode.OK);
        result.setStatus(tStatus);

        // get backend
        TBackend tBackend = request.getBackend();
        String host = tBackend.getHost();
        int bePort = tBackend.getBe_port();
        long beId;
        Backend backend = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackendWithBePort(host, bePort);
        if (backend != null) {
            beId = backend.getId();
        } else {
            ComputeNode computeNode = null;
            // Compute node only reports resource usage or datacache metrics or tasks.
            if (request.isSetResource_usage() || request.isSetDatacache_metrics() || request.isSetTasks()) {
                computeNode =
                        GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getComputeNodeWithBePort(host, bePort);
            }

            if (computeNode != null) {
                beId = computeNode.getId();
            } else {
                tStatus.setStatus_code(TStatusCode.INTERNAL_ERROR);
                List<String> errorMsgs = Lists.newArrayList();
                String accessibleHostPort = NetUtils.getHostPortInAccessibleFormat(host, bePort);
                errorMsgs.add("backend or compute node [" + accessibleHostPort + "] does not exist.");
                tStatus.setError_msgs(errorMsgs);
                return result;
            }
        }

        Map<TTaskType, Set<Long>> tasks = null;
        Map<String, TDisk> disks = null;
        Map<Long, TTablet> tablets = null;
        List<TWorkGroup> activeWorkGroups = null;
        TResourceUsage resourceUsage = null;
        TDataCacheMetrics dataCacheMetrics = null;
        long reportVersion = -1;

        ReportType reportType = ReportType.UNKNOWN_REPORT;
        if (request.isSetTasks()) {
            tasks = request.getTasks();
            reportType = ReportType.TASK_REPORT;
        }

        if (request.isSetDisks()) {
            if (reportType != ReportType.UNKNOWN_REPORT) {
                buildErrorResult(tStatus,
                        "invalid report request, multi fields " + reportType + " " + ReportType.TASK_REPORT);
                return result;
            }
            disks = request.getDisks();
            reportType = ReportType.DISK_REPORT;
        }

        if (request.isSetTablets()) {
            if (reportType != ReportType.UNKNOWN_REPORT) {
                buildErrorResult(tStatus,
                        "invalid report request, multi fields " + reportType + " " + ReportType.TABLET_REPORT);
                return result;
            }
            tablets = request.getTablets();
            reportVersion = request.getReport_version();
            reportType = ReportType.TABLET_REPORT;
        } else if (request.isSetTablet_list()) {
            if (reportType != ReportType.UNKNOWN_REPORT) {
                buildErrorResult(tStatus,
                        "invalid report request, multi fields " + reportType + " " + ReportType.TABLET_REPORT);
                return result;
            }
            // the 'tablets' member will be deprecated in the future.
            tablets = buildTabletMap(request.getTablet_list());
            reportVersion = request.getReport_version();
            reportType = ReportType.TABLET_REPORT;
        }

        if (backend != null && request.isSetTablet_max_compaction_score()) {
            backend.setTabletMaxCompactionScore(request.getTablet_max_compaction_score());
        }

        if (request.isSetActive_workgroups()) {
            if (reportType != ReportType.UNKNOWN_REPORT) {
                buildErrorResult(tStatus,
                        "invalid report request, multi fields " + reportType + " " + ReportType.RESOURCE_GROUP_REPORT);
                return result;
            }
            activeWorkGroups = request.active_workgroups;
            reportType = ReportType.RESOURCE_GROUP_REPORT;
        }

        if (request.isSetResource_usage()) {
            if (reportType != ReportType.UNKNOWN_REPORT) {
                buildErrorResult(tStatus,
                        "invalid report request, multi fields " + reportType + " " + ReportType.RESOURCE_USAGE_REPORT);
                return result;
            }

            resourceUsage = request.getResource_usage();
            reportType = ReportType.RESOURCE_USAGE_REPORT;
        }

        if (request.isSetDatacache_metrics()) {
            if (reportType != ReportType.UNKNOWN_REPORT) {
                buildErrorResult(tStatus,
                        "invalid report request, multi fields " + reportType + " " +
                                ReportType.DATACACHE_METRICS_REPORT);
                return result;
            }

            dataCacheMetrics = request.getDatacache_metrics();
            reportType = ReportType.DATACACHE_METRICS_REPORT;
        }

        List<TWorkGroupOp> workGroupOps =
                GlobalStateMgr.getCurrentState().getResourceGroupMgr().getResourceGroupsNeedToDeliver(beId);
        result.setWorkgroup_ops(workGroupOps);

        ReportTask reportTask =
                new ReportTask(beId, reportType, tasks, disks, tablets, reportVersion, activeWorkGroups, resourceUsage,
                        dataCacheMetrics);
        try {
            putToQueue(reportTask);
        } catch (IllegalStateException e) {
            // Demotion fence fired inside putToQueue. Propagate so LeaderImpl.report() can
            // translate this into a NOT_MASTER response and the BE re-resolves the new leader.
            throw e;
        } catch (Exception e) {
            tStatus.setStatus_code(TStatusCode.INTERNAL_ERROR);
            List<String> errorMsgs = Lists.newArrayList();
            errorMsgs.add(String.format("failed to put report task to queue. queue size: %s, resource usage queue size: %s",
                    reportQueue.size(), resourceReportQueue.size()));
            errorMsgs.add("err: " + e.getMessage());
            tStatus.setError_msgs(errorMsgs);

            LOG.warn(errorMsgs);
            return result;
        }

        LOG.debug("report received from be/computeNode {}. type: {}, current queue size: {}, resource usage queue size: {}",
                beId, reportType, reportQueue.size(), resourceReportQueue.size());
        return result;
    }

    private void buildErrorResult(TStatus tStatus, String msg) {
        tStatus.setStatus_code(TStatusCode.INTERNAL_ERROR);
        List<String> errorMsgs = Lists.newArrayList();
        errorMsgs.add(msg);
        tStatus.setError_msgs(errorMsgs);
        LOG.warn(errorMsgs);
    }

    private void putToQueue(ReportTask reportTask) throws Exception {
        if (isStopRequested()) {
            // Demotion is in progress: reject so the caller can translate this into a NOT_MASTER
            // response (see LeaderImpl#report). Silently dropping would ACK the request as OK and
            // the BE would never retry against the new leader, losing the report update.
            throw new IllegalStateException("report handler is stopped during leader demotion");
        }
        try (CloseableLock ignored = CloseableLock.lock(lock.writeLock())) {
            if (!pendingTaskMap.containsKey(reportTask.type)) {
                throw new Exception("Unknown report task type" + reportTask.toString());
            }
            Map<Long, ReportTask> pendingTasks = pendingTaskMap.get(reportTask.type);
            ReportTask oldTask = pendingTasks.get(reportTask.beId);
            if (oldTask == null) {
                BlockingQueue<Pair<Long, ReportType>> targetQueue = getQueueByType(reportTask.type);
                targetQueue.put(Pair.create(reportTask.beId, reportTask.type));
            } else {
                LOG.info("update be {} report task, type: {}", oldTask.beId, oldTask.type);
            }
            pendingTasks.put(reportTask.beId, reportTask);
        }
    }

    private BlockingQueue<Pair<Long, ReportType>> getQueueByType(ReportType reportType) {
        return RESOURCE_REPORT_TYPES.contains(reportType) ? resourceReportQueue : reportQueue;
    }

    private Map<Long, TTablet> buildTabletMap(List<TTablet> tabletList) {
        Map<Long, TTablet> tabletMap = Maps.newHashMap();
        for (TTablet tTablet : tabletList) {
            if (tTablet.getTablet_infos().isEmpty()) {
                continue;
            }

            tabletMap.put(tTablet.getTablet_infos().get(0).getTablet_id(), tTablet);
        }
        return tabletMap;
    }

    private static class ReportTask extends LeaderTask {

        public long beId;
        public ReportType type;
        private Map<TTaskType, Set<Long>> tasks;
        private Map<String, TDisk> disks;
        private Map<Long, TTablet> tablets;
        private long reportVersion;
        private List<TWorkGroup> activeWorkGroups;
        private TResourceUsage resourceUsage;
        private TDataCacheMetrics dataCacheMetrics;

        public ReportTask(long beId, ReportType type, Map<TTaskType, Set<Long>> tasks,
                          Map<String, TDisk> disks,
                          Map<Long, TTablet> tablets, long reportVersion,
                          List<TWorkGroup> activeWorkGroups,
                          TResourceUsage resourceUsage, TDataCacheMetrics dataCacheMetrics) {
            this.beId = beId;
            this.type = type;
            this.tasks = tasks;
            this.disks = disks;
            this.tablets = tablets;
            this.reportVersion = reportVersion;
            this.activeWorkGroups = activeWorkGroups;
            this.resourceUsage = resourceUsage;
            this.dataCacheMetrics = dataCacheMetrics;
        }

        public ReportTask(long beId, ReportType type, Map<Long, TTablet> tablets, long reportVersion) {
            this.beId = beId;
            this.type = type;
            this.tablets = tablets;
            this.reportVersion = reportVersion;
        }

        @Override
        protected void exec() {
            if (tasks != null) {
                ReportHandler.taskReport(beId, tasks);
            }
            if (disks != null) {
                ReportHandler.diskReport(beId, disks);
            }
            if (tablets != null) {
                ReportHandler.tabletReport(beId, tablets, reportVersion);
            }
            if (activeWorkGroups != null) {
                ReportHandler.workgroupReport(beId, activeWorkGroups);
            }
            if (resourceUsage != null) {
                ReportHandler.resourceUsageReport(beId, resourceUsage);
            }
            if (dataCacheMetrics != null) {
                ReportHandler.datacacheMetricsReport(beId, dataCacheMetrics);
            }
        }
    }

    private static void tabletReport(long backendId, Map<Long, TTablet> backendTablets, long backendReportVersion) {
        if (RunMode.isSharedDataMode()) {
            return;
        }
        long start = System.currentTimeMillis();
        LOG.info("backend[{}] reports {} tablet(s). report version: {}",
                backendId, backendTablets.size(), backendReportVersion);

        // storage medium map
        HashMap<Long, TStorageMedium> storageMediumMap =
                GlobalStateMgr.getCurrentState().getLocalMetastore().getPartitionIdToStorageMediumMap();

        // (db id, table id) -> tablet id
        ListMultimap<Pair<Long, Long>, Long> tabletSyncMap = ArrayListMultimap.create();
        // db id -> tablet id
        // (dbId, tableId) -> tabletIds, so deletion can lock a single table at a time.
        Table<Long, Long, List<Long>> tabletDeleteFromMeta = HashBasedTable.create();
        // tablet ids which schema hash is valid
        Set<Long> foundTabletsWithValidSchema = new HashSet<Long>();
        // storage medium -> tablet id
        ListMultimap<TStorageMedium, Long> tabletMigrationMap = ArrayListMultimap.create();

        // dbid -> txn id -> partition id -> [partition info]
        Map<Long, Map<Long, Map<Long, TPartitionVersionInfo>>> transactionsToPublish = Maps.newHashMap();

        Map<Long, Long> transactionsToCommitTime = Maps.newHashMap();
        ListMultimap<Long, Long> transactionsToClear = ArrayListMultimap.create();

        // db id -> tablet id
        ListMultimap<Long, Long> tabletRecoveryMap = ArrayListMultimap.create();

        Set<Long> tabletWithoutPartitionId = Sets.newHashSet();

        // 1. do the diff. find out (intersection) / (be - meta) / (meta - be)
        tabletReport(backendId, backendTablets, storageMediumMap,
                tabletSyncMap,
                tabletDeleteFromMeta,
                foundTabletsWithValidSchema,
                tabletMigrationMap,
                transactionsToPublish,
                transactionsToCommitTime,
                transactionsToClear,
                tabletRecoveryMap,
                tabletWithoutPartitionId);

        // 2. sync
        sync(backendTablets, tabletSyncMap, backendId, backendReportVersion);

        // 3. delete (meta - be)
        // BE will automatically drop defective tablets. these tablets should also be dropped in globalStateMgr
        deleteFromMeta(tabletDeleteFromMeta, backendId, backendReportVersion);

        // 4. handle (be - meta)
        deleteFromBackend(backendTablets, foundTabletsWithValidSchema, backendId);

        // 5. migration (ssd <-> hdd)
        handleMigration(tabletMigrationMap, backendId);

        // 6. send clear transactions to be
        handleClearTransactions(transactionsToClear, backendId);

        // 7. send publish version request to be
        handleRepublishVersionInfo(transactionsToPublish, transactionsToCommitTime, backendId);

        // 8. send recover request to be
        handleRecoverTablet(tabletRecoveryMap, backendTablets, backendId);

        // 9. send set tablet partition info to be
        handleSetTabletPartitionId(backendId, tabletWithoutPartitionId);

        // 10. send set tablet enable persistent index to be
        handleSetTabletEnablePersistentIndex(backendId, backendTablets);

        // 11. send set table binlog config to be
        handleSetTabletBinlogConfig(backendId, backendTablets);

        // 11.5. flat_json_config reconciliation — re-push when BE-reported version is behind.
        handleSetTabletFlatJsonConfig(backendId, backendTablets);

        // 12. send primary index cache expire sec to be
        handleSetPrimaryIndexCacheExpireSec(backendId, backendTablets);

        // 13. send update tablet schema to be
        handleUpdateTableSchema(backendId, backendTablets);

        final SystemInfoService currentSystemInfo = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
        Backend reportBackend = currentSystemInfo.getBackend(backendId);
        if (reportBackend != null) {
            BackendStatus backendStatus = reportBackend.getBackendStatus();
            backendStatus.lastSuccessReportTabletsTimeMs = start;
        }

        long cost = System.currentTimeMillis() - start;
        if (cost > MAX_REPORT_HANDLING_TIME_LOGGING_THRESHOLD_MS) {
            LOG.info("tablet report from backend[{}] cost: {} ms", backendId, cost);
        }
    }

    public static void tabletReport(long backendId, Map<Long, TTablet> backendTablets,
                                    final HashMap<Long, TStorageMedium> storageMediumMap,
                                    ListMultimap<Pair<Long, Long>, Long> tabletSyncMap,
                                    Table<Long, Long, List<Long>> tabletDeleteFromMeta,
                                    Set<Long> foundTabletsWithValidSchema,
                                    ListMultimap<TStorageMedium, Long> tabletMigrationMap,
                                    Map<Long, Map<Long, Map<Long, TPartitionVersionInfo>>> transactionsToPublish,
                                    Map<Long, Long> transactionsToCommitTime,
                                    ListMultimap<Long, Long> transactionsToClear,
                                    ListMultimap<Long, Long> tabletRecoveryMap,
                                    Set<Long> tabletWithoutPartitionId) {

        for (TTablet backendTablet : backendTablets.values()) {
            for (TTabletInfo tabletInfo : backendTablet.tablet_infos) {
                if (!tabletInfo.isSetPartition_id() || tabletInfo.getPartition_id() < 1) {
                    tabletWithoutPartitionId.add(tabletInfo.getTablet_id());
                }
            }
        }

        int backendStorageTypeCnt = -1;
        Backend be = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackend(backendId);
        if (be != null) {
            backendStorageTypeCnt = be.getAvailableBackendStorageTypeCnt();
        }

        TabletInvertedIndex tabletInvertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        long start = System.currentTimeMillis();
        LOG.debug("begin to do tablet diff with backend[{}]. num: {}", backendId, backendTablets.size());
        List<Long> tabletsId = tabletInvertedIndex.getTabletIdsByBackendId(backendId);

        // traverse replicas in meta with this backend
        for (Long tabletId : tabletsId) {
            TabletMeta tabletMeta = tabletInvertedIndex.getTabletMeta(tabletId);
            if (tabletMeta == null) {
                LOG.info("tablet {} no longer exists when diff backend {}, skip it", tabletId, backendId);
                continue;
            }

            if (tabletMeta.isLakeTablet()) {
                continue;
            }

            if (backendTablets.containsKey(tabletId)) {
                TTablet backendTablet = backendTablets.get(tabletId);
                Replica replica = tabletInvertedIndex.getReplica(tabletId, backendId);
                if (replica == null) {
                    LOG.info("replica of tablet {} on backend {} no longer exists in FE, skip diff", tabletId, backendId);
                    continue;
                }

                for (TTabletInfo backendTabletInfo : backendTablet.getTablet_infos()) {
                    if (backendTabletInfo.isSetIs_error_state()) {
                        replica.setIsErrorState(backendTabletInfo.is_error_state);
                    }
                    if (backendTabletInfo.isSetMax_rowset_creation_time()) {
                        replica.setMaxRowsetCreationTime(backendTabletInfo.max_rowset_creation_time);
                    }
                    foundTabletsWithValidSchema.add(tabletId);
                    // 1. (intersection)
                    if (needSync(replica, backendTabletInfo)) {
                        // need sync
                        tabletSyncMap.put(Pair.create(tabletMeta.getDbId(), tabletMeta.getTableId()), tabletId);
                    }

                    // check and set path,
                    // path info of replica is only saved in Leader FE
                    if (backendTabletInfo.isSetPath_hash() &&
                            replica.getPathHash() != backendTabletInfo.getPath_hash()) {
                        replica.setPathHash(backendTabletInfo.getPath_hash());
                    }

                    if (backendTabletInfo.isSetSchema_hash() && replica.getState() == ReplicaState.NORMAL
                            && replica.getSchemaHash() != backendTabletInfo.getSchema_hash()) {
                        // update the schema hash only when replica is normal
                        replica.setSchemaHash(backendTabletInfo.getSchema_hash());
                    }

                    if (!isRestoreReplica(replica, tabletMeta) &&
                            needRecover(replica, backendTabletInfo)) {
                        LOG.warn("replica {} of tablet {} on backend {} need recovery. "
                                        + "replica in FE: {}, report version {}, report schema hash: {},"
                                        + " is bad: {}",
                                replica.getId(), tabletId, backendId,
                                replica, backendTabletInfo.getVersion(), backendTabletInfo.getSchema_hash(),
                                backendTabletInfo.isSetUsed() ? backendTabletInfo.isUsed() : "unknown");
                        tabletRecoveryMap.put(tabletMeta.getDbId(), tabletId);
                    }

                    replica.setLastReportVersion(backendTabletInfo.getVersion());

                    // check if tablet needs migration
                    long physicalPartitionId = tabletMeta.getPhysicalPartitionId();
                    OlapTable olapTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                            .getTable(tabletMeta.getDbId(), tabletMeta.getTableId());
                    if (olapTable == null) {
                        continue;
                    }
                    PhysicalPartition physicalPartition = olapTable.getPhysicalPartition(physicalPartitionId);
                    if (physicalPartition == null) {
                        continue;
                    }

                    // A replica can end up with a permanent hole in its version chain that normal publish
                    // can never fill (BE keeps reporting version_miss with a frozen continuous version).
                    // Route it into the existing recovery path so it is marked bad and cloned. Skip restore
                    // tables, like needRecover above (here olapTable is already resolved, so check it directly).
                    if (olapTable.getState() != OlapTable.OlapTableState.RESTORE) {
                        MaterializedIndex materializedIndex = physicalPartition.getIndex(tabletMeta.getIndexId());
                        LocalTablet localTablet = materializedIndex == null
                                ? null : (LocalTablet) materializedIndex.getTablet(tabletId);
                        if (localTablet != null && needRecoverVersionMiss(olapTable, localTablet, replica,
                                physicalPartition.getVisibleVersion(), backendTabletInfo)) {
                            LOG.warn("replica {} of tablet {} on backend {} misses version persistently and "
                                            + "cannot self-heal, mark it for recovery. replica in FE: {}, "
                                            + "report version {}, partition visible version {}",
                                    replica.getId(), tabletId, backendId, replica,
                                    backendTabletInfo.getVersion(), physicalPartition.getVisibleVersion());
                            tabletRecoveryMap.put(tabletMeta.getDbId(), tabletId);
                        }
                    }

                    TStorageMedium storageMedium = storageMediumMap.get(physicalPartition.getParentId());
                    if (storageMedium != null && backendTabletInfo.isSetStorage_medium()) {
                        if (storageMedium != backendTabletInfo.getStorage_medium()) {
                            // If storage medium is less than 1, there is no need to send migration tasks to BE.
                            // Because BE will ignore this request.
                            if (backendStorageTypeCnt <= 1) {
                                LOG.debug("available storage medium type count is less than 1, " +
                                                "no need to send migrate task. tabletId={}, backendId={}.",
                                        tabletMeta, backendId);
                            } else {
                                tabletMigrationMap.put(storageMedium, tabletId);
                            }
                        }
                        if (storageMedium != tabletMeta.getStorageMedium()) {
                            tabletMeta.setStorageMedium(storageMedium);
                        }
                    }
                    // check if we should clear transactions
                    if (backendTabletInfo.isSetTransaction_ids()) {
                        List<Long> transactionIds = backendTabletInfo.getTransaction_ids();
                        GlobalTransactionMgr transactionMgr =
                                GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
                        for (Long transactionId : transactionIds) {
                            TransactionState transactionState =
                                    transactionMgr.getTransactionState(tabletMeta.getDbId(), transactionId);
                            if (transactionState == null ||
                                    transactionState.getTransactionStatus() == TransactionStatus.ABORTED) {
                                transactionsToClear.put(transactionId, physicalPartitionId);
                                LOG.debug("transaction id [{}] is not valid any more, "
                                        + "clear it from backend [{}]", transactionId, backendId);
                            } else if (transactionState.getTransactionStatus() ==
                                    TransactionStatus.VISIBLE) {
                                TableCommitInfo tableCommitInfo =
                                        transactionState.getTableCommitInfo(tabletMeta.getTableId());
                                PartitionCommitInfo partitionCommitInfo =
                                        tableCommitInfo.getPartitionCommitInfo(physicalPartitionId);
                                if (partitionCommitInfo == null) {
                                    /*
                                     * This may happen as follows:
                                     * 1. txn is committed on BE, and report commit info to FE
                                     * 2. FE received report and begin to assemble partitionCommitInfos.
                                     * 3. At the same time, some partitions have been dropped, so
                                     *    partitionCommitInfos does not contain these partitions.
                                     * 4. So we will not able to get partitionCommitInfo here.
                                     *
                                     * Or a load double-wrote into the temp partition of an online optimize
                                     * and committed before the job fixed the version its rewrite copies,
                                     * which then left the temp partition out of the transaction. Either
                                     * way the visible transaction will never publish the partition, and
                                     * a temp partition outlives it: clear what the BE committed for it.
                                     */
                                    LOG.info(
                                            "failed to find partition commit info, clear it. table: {}, " +
                                                    "partition: {}, tablet: {}, txn_id: {}",
                                            tabletMeta.getTableId(), physicalPartitionId, tabletId,
                                            transactionState.getTransactionId());
                                    transactionsToClear.put(transactionId, physicalPartitionId);
                                } else {
                                    TPartitionVersionInfo versionInfo =
                                            new TPartitionVersionInfo(physicalPartitionId,
                                                    partitionCommitInfo.getVersion(), 0);
                                    versionInfo.setGtid(transactionState.getGlobalTransactionId());
                                    Map<Long, Map<Long, TPartitionVersionInfo>> txnMap =
                                            transactionsToPublish.computeIfAbsent(
                                                    transactionState.getDbId(), k -> Maps.newHashMap());
                                    Map<Long, TPartitionVersionInfo> partitionMap =
                                            txnMap.computeIfAbsent(transactionId, k -> Maps.newHashMap());
                                    partitionMap.put(versionInfo.getPartition_id(), versionInfo);
                                    transactionsToCommitTime.put(transactionId,
                                            transactionState.getCommitTime());
                                }
                            }
                        }
                    } // end for txn id

                    // update replica's version count
                    // no need to write log, and no need to get db lock.
                    if (backendTabletInfo.isSetVersion_count()) {
                        replica.setVersionCount(backendTabletInfo.getVersion_count());
                    }
                }
            } else {
                // 2. (meta - be)
                // may need delete from meta
                LOG.debug("backend[{}] does not report tablet[{}-{}]", backendId, tabletId, tabletMeta);
                List<Long> tabletIds = tabletDeleteFromMeta.get(tabletMeta.getDbId(), tabletMeta.getTableId());
                if (tabletIds == null) {
                    tabletIds = Lists.newArrayList();
                    tabletDeleteFromMeta.put(tabletMeta.getDbId(), tabletMeta.getTableId(), tabletIds);
                }
                tabletIds.add(tabletId);
            }
        } // end for replicaMetaWithBackend

        long end = System.currentTimeMillis();
        LOG.info("finished to do tablet diff with backend[{}]. sync: {}. metaDel: {}. foundValid: {}. "
                        + " migration: {}. found invalid transactions {}. found republish transactions {} "
                        + " cost: {} ms", backendId, tabletSyncMap.size(),
                tabletDeleteFromMeta.values().stream().mapToInt(List::size).sum(), foundTabletsWithValidSchema.size(),
                tabletMigrationMap.size(), transactionsToClear.size(), transactionsToPublish.size(), (end - start));
    }

    private static boolean needSync(Replica replicaInFe, TTabletInfo backendTabletInfo) {
        if (backendTabletInfo.isSetUsed() && !backendTabletInfo.isUsed()) {
            // tablet is bad, do not sync
            // it will be handled in needRecovery()
            return false;
        }

        if (replicaInFe.getState() == ReplicaState.ALTER) {
            // ignore the replica is ALTER state. its version will be taken care by load process and alter table process
            return false;
        }

        long versionInFe = replicaInFe.getVersion();

        // backend replica's version is equal to replica in FE, but replica in FE is bad, while backend replica is good, sync it
        if (backendTabletInfo.getVersion() > versionInFe) {
            // backend replica's version is larger or newer than replica in FE, sync it.
            return true;
        } else {
            return versionInFe == backendTabletInfo.getVersion() &&
                    replicaInFe.isBad();
        }
    }

    private static boolean isRestoreReplica(Replica replica, TabletMeta tabletMeta) {
        if (tabletMeta != null) {
            long dbId = tabletMeta.getDbId();
            long tableId = tabletMeta.getTableId();

            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
            if (db != null) {
                // getTable is thread-safe for caller, lock free
                com.starrocks.catalog.Table tbl = db.getTable(tableId);
                if (tbl != null && tbl instanceof OlapTable) {
                    OlapTable olapTable = (OlapTable) tbl;
                    if (olapTable.getState() == OlapTable.OlapTableState.RESTORE) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    /**
     * Be will set `used' to false for bad replicas and `version_miss' to true for replicas with hole
     * in their version chain. In either case, those replicas need to be fixed by TabletScheduler.
     */
    private static boolean needRecover(Replica replicaInFe, TTabletInfo backendTabletInfo) {
        if (replicaInFe.getState() != ReplicaState.NORMAL) {
            // only normal replica need recover
            // case:
            // the replica's state is CLONE, which means this a newly created replica in clone process.
            // and an old out-of-date replica reports here, and this report should not mark this replica as
            // 'need recovery'.
            // Other state such as ROLLUP/SCHEMA_CHANGE, the replica behavior is unknown, so for safety reason,
            // also not mark this replica as 'need recovery'.
            return false;
        }

        if (backendTabletInfo.getVersion() == -1) {
            // no data file exist on BE, maybe this is a newly created schema change tablet. no need to recovery
            return false;
        }

        if (backendTabletInfo.isSetUsed() && !backendTabletInfo.isUsed()) {
            // tablet is bad
            return true;
        }

        // lastReportVersion should be increased monotonically.
        return backendTabletInfo.getVersion() < replicaInFe.getLastReportVersion();
    }

    /**
     * Detect a replica that is stuck with a permanent hole in its version chain. This happens when a clone
     * races with publish so a middle version is skipped while later versions keep landing: BE reports
     * version_miss=true and its reported version (max_continuous_version) stays frozen below the partition's
     * visible version. Such a replica can never catch up through normal publish, so it must be repaired by a
     * clone. We route it through the same recovery path as a bad replica (handleRecoverTablet -> setBad), which
     * removes it from query routing and write-target selection and lets TabletScheduler clone a fresh copy.
     *
     * <p>The detection is deliberately conservative: it only fires once the same below-visible continuous
     * version has been reported with version_miss on two consecutive reports (so a transient out-of-order
     * publish that fills quickly is not mistaken for a stuck hole), and only when another replica is
     * genuinely caught up to act as query/clone source, so the tablet is never stranded (single-replica
     * tablets are skipped). PK, colocate and restore tablets are excluded.
     *
     * <p>This method also maintains the replica's version-miss debounce baseline as a side effect, so it must
     * be called for every (non-restore) report of a normal tablet, including healthy ones, to reset it.
     */
    private static boolean needRecoverVersionMiss(OlapTable olapTable, LocalTablet tablet, Replica replica,
                                                  long visibleVersion, TTabletInfo backendTabletInfo) {
        // Unconditional filters first: these replicas are never recovered by this path, so return before
        // touching the debounce baseline below (no needless getter/setter).
        if (replica.getState() != ReplicaState.NORMAL || replica.isBad()) {
            return false;
        }
        // Replicas reported as unusable (used==false) are already handled by needRecover().
        if (backendTabletInfo.isSetUsed() && !backendTabletInfo.isUsed()) {
            return false;
        }
        // Primary-key tablets recover version errors through their own is_error_state path.
        if (olapTable.getKeysType() == KeysType.PRIMARY_KEYS) {
            return false;
        }
        // Colocate bad replicas take a different scheduler route (COLOCATE_REDUNDANT force-drop), out of
        // scope for this fix. Checked last among the filters since it takes a global read lock.
        if (GlobalStateMgr.getCurrentState().getColocateTableIndex().isColocateTable(olapTable.getId())) {
            return false;
        }

        // A version hole below the visible version that normal publish has not filled. Confirm it persists
        // across two consecutive reports: the baseline holds the previous such report's continuous version,
        // and is reset whenever the replica is not in this state, so a prior healthy report at the same
        // version cannot be mistaken for a confirmation.
        boolean versionMiss = backendTabletInfo.isSetVersion_miss() && backendTabletInfo.isVersion_miss();
        long reportedContinuousVersion = backendTabletInfo.getVersion();
        boolean holeBelowVisible = versionMiss && reportedContinuousVersion < visibleVersion;
        boolean confirmedAcrossReports =
                holeBelowVisible && replica.getVersionMissBaselineVersion() == reportedContinuousVersion;
        replica.setVersionMissBaselineVersion(holeBelowVisible ? reportedContinuousVersion : -1L);
        if (!confirmedAcrossReports) {
            return false;
        }
        // Never strand the tablet: only recover when another replica is genuinely caught up and can serve as
        // both query source and clone source.
        return hasCaughtUpSourceReplicaOnAnotherBackend(tablet, replica, visibleVersion);
    }

    /**
     * Whether the tablet has, on a backend other than the holed replica's, a healthy replica that is caught
     * up to the visible version and can act as a query/clone source. Used by {@link #needRecoverVersionMiss}
     * to avoid stranding a tablet that has no usable copy elsewhere.
     *
     * <p>The catch-up check uses {@link Replica#getLastReportVersion()}, which is set straight from the BE
     * report, so (unlike the FE-side {@code Replica.version} that the version-miss bug inflates) it reflects
     * the backend's true continuous version and proves the candidate genuinely holds the data.
     */
    private static boolean hasCaughtUpSourceReplicaOnAnotherBackend(LocalTablet tablet, Replica holedReplica,
                                                                    long visibleVersion) {
        SystemInfoService systemInfoService = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
        for (Replica candidate : tablet.getAllReplicas()) {
            if (candidate.getBackendId() == holedReplica.getBackendId()) {
                continue;
            }
            if (candidate.isBad() || candidate.isErrorState() || candidate.getState() != ReplicaState.NORMAL
                    || candidate.getLastFailedVersion() > 0) {
                continue;
            }
            // lastReportVersion comes straight from the BE report, so (unlike the masked Replica.version) it
            // reflects the candidate's true continuous version and proves it genuinely holds the data.
            if (candidate.getLastReportVersion() < visibleVersion) {
                continue;
            }
            Backend candidateBackend = systemInfoService.getBackend(candidate.getBackendId());
            if (candidateBackend != null && candidateBackend.isAlive()) {
                return true;
            }
        }
        return false;
    }

    private static void taskReport(long backendId, Map<TTaskType, Set<Long>> runningTasks) {
        LOG.debug("begin to handle task report from backend {}", backendId);
        long start = System.currentTimeMillis();

        if (LOG.isDebugEnabled()) {
            for (TTaskType type : runningTasks.keySet()) {
                Set<Long> taskSet = runningTasks.get(type);
                if (!taskSet.isEmpty()) {
                    String signatures = StringUtils.join(taskSet, ", ");
                    LOG.debug("backend task[{}]: {}", type.name(), signatures);
                }
            }
        }

        List<AgentTask> diffTasks = AgentTaskQueue.getDiffTasks(backendId, runningTasks);

        AgentBatchTask batchTask = new AgentBatchTask();
        long taskReportTime = System.currentTimeMillis();
        for (AgentTask task : diffTasks) {
            // these tasks no need to do diff
            // 1. CREATE
            // 2. SYNC DELETE
            // 3. CHECK_CONSISTENCY
            if (task.getTaskType() == TTaskType.CREATE || task.getTaskType() == TTaskType.CHECK_CONSISTENCY) {
                continue;
            }

            // to escape sending duplicate agent task to be
            if (task.shouldResend(taskReportTime)) {
                batchTask.addTask(task);
            }
        }

        LOG.debug("get {} diff task(s) to resend", batchTask.getTaskNum());
        if (batchTask.getTaskNum() > 0) {
            AgentTaskExecutor.submit(batchTask);
        }

        long cost = System.currentTimeMillis() - start;
        if (batchTask.getTaskNum() != 0 || cost > MAX_REPORT_HANDLING_TIME_LOGGING_THRESHOLD_MS) {
            LOG.info("finished to handle task report from backend {}, diff task num: {}. cost: {} ms",
                    backendId, batchTask.getTaskNum(), cost);
        }
    }

    private static void diskReport(long backendId, Map<String, TDisk> backendDisks) {
        LOG.debug("begin to handle disk report from backend {}", backendId);
        long start = System.currentTimeMillis();
        Backend backend = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackend(backendId);
        if (backend == null) {
            LOG.warn("backend doesn't exist. id: " + backendId);
            return;
        }

        backend.updateDisks(backendDisks, GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo());
        long cost = System.currentTimeMillis() - start;
        if (cost > MAX_REPORT_HANDLING_TIME_LOGGING_THRESHOLD_MS) {
            LOG.info("finished to handle disk report from backend {}, cost: {} ms",
                    backendId, cost);
        }
    }

    private static void workgroupReport(long backendId, List<TWorkGroup> workGroups) {
        LOG.debug("begin to handle workgroup report from backend{}", backendId);
        long start = System.currentTimeMillis();
        Backend backend = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackend(backendId);
        if (backend == null) {
            LOG.warn("backend does't exist. id: " + backendId);
        }
        GlobalStateMgr.getCurrentState().getResourceGroupMgr().saveActiveResourceGroupsForBe(backendId, workGroups);
        LOG.debug("finished to handle workgroup report from backend{}, cost: {} ms, num: {}",
                backendId, System.currentTimeMillis() - start, workGroups.size());
    }

    // For test.
    public static void testHandleResourceUsageReport(long backendId, TResourceUsage usage) {
        resourceUsageReport(backendId, usage);
    }

    private static void resourceUsageReport(long backendId, TResourceUsage usage) {
        LOG.debug("begin to handle resource usage report from backend {}", backendId);
        long start = System.currentTimeMillis();
        GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().updateResourceUsage(
                backendId, usage.getNum_running_queries(), usage.getMem_used_bytes(),
                usage.getCpu_used_permille(), usage.isSetGroup_usages() ? usage.getGroup_usages() : null);
        GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().updateRemainingWork(backendId, usage);
        LOG.debug("finished to handle resource usage report from backend {}, cost: {} ms",
                backendId, (System.currentTimeMillis() - start));
    }

    private static void datacacheMetricsReport(long backendId, TDataCacheMetrics metrics) {
        LOG.debug("begin to handle datacache metrics report from backend {}", backendId);
        GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo()
                .updateDataCacheMetrics(backendId, DataCacheMetrics.buildFromThrift(metrics));
    }

    private static void sync(Map<Long, TTablet> backendTablets, ListMultimap<Pair<Long, Long>, Long> tabletSyncMap,
                             long backendId, long backendReportVersion) {
        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        for (Pair<Long, Long> dbTableId : tabletSyncMap.keySet()) {
            long dbId = dbTableId.first;
            long tableId = dbTableId.second;

            Database db = globalStateMgr.getLocalMetastore().getDbIncludeRecycleBin(dbId);
            if (db == null) {
                continue;
            }

            OlapTable olapTable = (OlapTable) globalStateMgr.getLocalMetastore().getTableIncludeRecycleBin(db, tableId);
            if (olapTable == null) {
                continue;
            }

            List<Long> allTabletIds = tabletSyncMap.get(dbTableId);
            int offset = 0;

            LOG.info("before sync tablets in db[{}], table[{}]. report num: {}. backend[{}]",
                    dbId, tableId, allTabletIds.size(), backendId);
            while (offset < allTabletIds.size()) {
                int syncCounter = 0;
                int logSyncCounter = 0;
                List<Long> tabletIds = allTabletIds.subList(offset, allTabletIds.size());
                Locker locker = new Locker();
                locker.lockTableWithIntensiveDbLock(dbId, tableId, LockType.WRITE);
                try {
                    // Get the table by tableId again, ensure it still exists under the lock.
                    olapTable = (OlapTable) globalStateMgr.getLocalMetastore().getTableIncludeRecycleBin(db, tableId);
                    if (olapTable == null) {
                        break;
                    }

                    List<TabletMeta> tabletMetaList = invertedIndex.getTabletMetaList(tabletIds);
                    for (int i = 0; i < tabletMetaList.size(); i++) {
                        offset++;
                        TabletMeta tabletMeta = tabletMetaList.get(i);
                        if (tabletMeta == TabletInvertedIndex.NOT_EXIST_TABLET_META) {
                            continue;
                        }
                        long tabletId = tabletIds.get(i);
                        long physicalPartitionId = tabletMeta.getPhysicalPartitionId();

                        LOG.debug("sync tablet {} partition {} in db[{}]. backend[{}]",
                                tabletId, physicalPartitionId, dbId, backendId);

                        PhysicalPartition partition = globalStateMgr.getLocalMetastore()
                                .getPhysicalPartitionIncludeRecycleBin(olapTable, physicalPartitionId);
                        if (partition == null) {
                            continue;
                        }

                        long indexId = tabletMeta.getIndexId();
                        MaterializedIndex index = partition.getIndex(indexId);
                        if (index == null) {
                            continue;
                        }
                        int schemaHash = olapTable.getSchemaHashByIndexMetaId(index.getMetaId());

                        LocalTablet tablet = (LocalTablet) index.getTablet(tabletId);
                        if (tablet == null) {
                            continue;
                        }

                        Replica replica = tablet.getReplicaByBackendId(backendId);
                        if (replica == null) {
                            continue;
                        }
                        // yiguolei: it is very important here, if the replica is under schema change or
                        // rollup
                        // should ignore the report.
                        // eg.
                        // original replica import successfully, but the dest schema change replica
                        // failed
                        // the fe will sync the replica with the original replica, but ignore the schema
                        // change replica.
                        // if the last failed version is changed, then fe will think schema change
                        // successfully.
                        // this is an fatal error.
                        if (replica.getState() == ReplicaState.NORMAL) {
                            long metaVersion = replica.getVersion();
                            long backendVersion = -1L;
                            long backendMinReadableVersion = 0;
                            long rowCount = -1L;
                            long dataSize = -1L;
                            // schema change maybe successfully in fe, but not inform be, then be will
                            // report two schema hash
                            // just select the dest schema hash
                            for (TTabletInfo tabletInfo : backendTablets.get(tabletId).getTablet_infos()) {
                                if (tabletInfo.getSchema_hash() == schemaHash) {
                                    if (Config.enable_sync_publish) {
                                        backendVersion = tabletInfo.getMax_readable_version();
                                    } else {
                                        backendVersion = tabletInfo.getVersion();
                                    }
                                    backendMinReadableVersion = tabletInfo.getMin_readable_version();
                                    rowCount = tabletInfo.getRow_count();
                                    dataSize = tabletInfo.getData_size();
                                    break;
                                }
                            }
                            if (backendVersion == -1L) {
                                continue;
                            }

                            // 1. replica is not set bad force
                            // 2. metaVersion < backendVersion or (metaVersion == backendVersion &&
                            // replica.isBad())
                            if (!replica.isSetBadForce() &&
                                    ((metaVersion < backendVersion) ||
                                            (metaVersion == backendVersion && replica.isBad()))) {

                                // happens when
                                // 1. PUSH finished in BE but failed or not yet report to FE
                                // 2. repair for VERSION_INCOMPLETE finished in BE, but failed or not yet report
                                // to FE
                                replica.updateRowCount(backendVersion, backendMinReadableVersion, dataSize, rowCount);

                                if (replica.getLastFailedVersion() < 0) {
                                    // last failed version < 0 means this replica becomes health after sync,
                                    // so we write an edit log to sync this operation
                                    ReplicaPersistInfo info = ReplicaPersistInfo.createForClone(dbId, tableId,
                                            physicalPartitionId, indexId, tabletId, backendId, replica.getId(),
                                            replica.getVersion(), schemaHash,
                                            dataSize, rowCount,
                                            replica.getLastFailedVersion(),
                                            replica.getLastSuccessVersion(),
                                            replica.getMinReadableVersion());
                                    GlobalStateMgr.getCurrentState().getEditLog().logUpdateReplica(info, wal -> {
                                        replica.setBad(false);
                                    });
                                    ++logSyncCounter;
                                }

                                ++syncCounter;
                                LOG.debug("sync replica {} of tablet {} in backend {} in db {}. report version: {}",
                                        replica.getId(), tabletId, backendId, dbId, backendReportVersion);
                            } else {
                                LOG.debug("replica {} of tablet {} in backend {} version is changed"
                                                + " between check and real sync. meta[{}]. backend[{}]",
                                        replica.getId(), tabletId, backendId, metaVersion,
                                        backendVersion);
                            }
                        }
                        // update replica operation is heavy, couldn't do much in table write lock
                        if (logSyncCounter > 10) {
                            break;
                        }
                    } // end for tabletMetaSyncMap
                } finally {
                    locker.unLockTableWithIntensiveDbLock(dbId, tableId, LockType.WRITE);
                }
                LOG.info("sync {} update {} in {} tablets in db[{}], table[{}]. backend[{}]", syncCounter, logSyncCounter,
                        offset, dbId, tableId, backendId);
            }
        } // end for dbs
    }

    protected static void deleteFromMeta(Table<Long, Long, List<Long>> tabletDeleteFromMeta, long backendId,
                                       long backendReportVersion) {
        AgentBatchTask createReplicaBatchTask = new AgentBatchTask();
        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        Map<Long, DiskInfo> hashToDiskInfo = new HashMap<>();
        for (DiskInfo diskInfo : GlobalStateMgr.getCurrentState().getNodeMgr()
                .getClusterInfo().getBackend(backendId).getDisks().values()) {
            hashToDiskInfo.put(diskInfo.getPathHash(), diskInfo);
        }
        List<LocalTablet> deleteTablets = new ArrayList<>();
        List<ReplicaPersistInfo> replicaPersistInfoList = new ArrayList<>();
        // tabletDeleteFromMeta is grouped by (dbId, tableId), so each batch of doomed tablets is
        // table-local. Scope the WRITE to that single table with an intensive lock instead of a
        // full DB WRITE that would block every other table on this frequent BE-report path. The
        // genuinely destructive delete happens in a later batch-delete callback outside this lock,
        // guarded by LocalTablet's own tablet write lock.
        TABLE_TRAVERSE:
        for (Table.Cell<Long, Long, List<Long>> cell : tabletDeleteFromMeta.cellSet()) {
            long dbId = cell.getRowKey();
            long tableId = cell.getColumnKey();
            Database db = globalStateMgr.getLocalMetastore().getDbIncludeRecycleBin(dbId);
            if (db == null) {
                continue;
            }
            List<Long> tabletIds = cell.getValue();
            Locker locker = new Locker();
            locker.lockTableWithIntensiveDbLock(dbId, tableId, LockType.WRITE);
            boolean locked = true;
            long lockStartTime = System.currentTimeMillis();
            try {
                int deleteCounter = 0;
                // Snapshot tablet metadata only after acquiring the table lock. A concurrent
                // truncate/drop cannot run while we hold the lock, so the loop never acts on
                // tablets that were removed from TabletInvertedIndex while we waited for the lock.
                // Refreshed after every periodic relock for the same reason.
                List<TabletMeta> tabletMetaList = invertedIndex.getTabletMetaList(tabletIds);
                for (int i = 0; i < tabletMetaList.size(); i++) {
                    // Because we need to write bdb with the table write lock hold,
                    // to avoid block other threads too long, we periodically release and
                    // acquire the table write lock (every maxDbWLockHoldingTimeMs milliseconds).
                    long currentTime = System.currentTimeMillis();
                    if (currentTime - lockStartTime > maxDbWLockHoldingTimeMs) {
                        locker.unLockTableWithIntensiveDbLock(dbId, tableId, LockType.WRITE);
                        locked = false;
                        db = globalStateMgr.getLocalMetastore().getDbIncludeRecycleBin(dbId);
                        if (db == null) {
                            continue TABLE_TRAVERSE;
                        }
                        locker.lockTableWithIntensiveDbLock(dbId, tableId, LockType.WRITE);
                        locked = true;
                        lockStartTime = currentTime;
                        // Re-read metadata under the freshly re-acquired lock so we never act on
                        // tablets that were truncated/dropped while the lock was released.
                        tabletMetaList = invertedIndex.getTabletMetaList(tabletIds);
                    }

                    TabletMeta tabletMeta = tabletMetaList.get(i);
                    if (tabletMeta == TabletInvertedIndex.NOT_EXIST_TABLET_META) {
                        continue;
                    }
                    long tabletId = tabletIds.get(i);
                    long partitionId = tabletMeta.getPhysicalPartitionId();

                    LOG.debug("delete tablet {} in partition {} of table {} in db {} from meta. backend[{}]",
                            tabletId, partitionId, tableId, dbId, backendId);

                    // Fast path: skip the heavy db/table/partition/index walk when the BE's report
                    // is already stale and the disk is still online. Order matters:
                    //   1. Check the version first — cheap, single counter read. The common
                    //      non-stale case pays only this and exits the fast path immediately
                    //      (no probe, no map lookup).
                    //   2. Only when stale, probe TabletInvertedIndex for the replica. The probe
                    //      is opportunistic: if it positively identifies an ONLINE disk for the
                    //      backend we skip immediately; otherwise (probe missing, disk null/offline)
                    //      we fall through to the authoritative catalog walk below — the inverted
                    //      index is not the source of truth (e.g. RestoreJob adds replicas to the
                    //      tablet with updateInvertedIndex=false), so a probe miss must NOT short
                    //      circuit deletion / setBad handling.
                    long currentBackendReportVersion = GlobalStateMgr.getCurrentState().getNodeMgr()
                            .getClusterInfo().getBackendReportVersion(backendId);
                    if (backendReportVersion < currentBackendReportVersion) {
                        Replica probeReplica = invertedIndex.getReplica(tabletId, backendId);
                        if (probeReplica != null) {
                            DiskInfo probeDiskInfo = hashToDiskInfo.get(probeReplica.getPathHash());
                            if (probeDiskInfo != null
                                    && probeDiskInfo.getState() == DiskInfo.DiskState.ONLINE) {
                                LOG.warn("report Version from be: {} is outdated, report version in request: {}, "
                                                + "latest report version: {}, ignore tablet: {}",
                                        backendId, backendReportVersion, currentBackendReportVersion, tabletId);
                                continue;
                            }
                        }
                    }

                    OlapTable olapTable = (OlapTable) globalStateMgr.getLocalMetastore().getTableIncludeRecycleBin(db, tableId);
                    if (olapTable == null) {
                        continue;
                    }

                    PhysicalPartition partition = globalStateMgr.getLocalMetastore()
                            .getPhysicalPartitionIncludeRecycleBin(olapTable, partitionId);
                    if (partition == null) {
                        continue;
                    }

                    short replicationNum =
                            globalStateMgr.getLocalMetastore().getReplicationNumIncludeRecycleBin(olapTable.getPartitionInfo(),
                                    partition.getParentId());
                    if (replicationNum == (short) -1) {
                        continue;
                    }

                    long indexId = tabletMeta.getIndexId();
                    MaterializedIndex index = partition.getIndex(indexId);
                    if (index == null) {
                        continue;
                    }
                    if (index.getState() == IndexState.SHADOW) {
                        // This index is under schema change or rollup, tablet may not be created on BE.
                        // ignore it.
                        continue;
                    }

                    LocalTablet tablet = (LocalTablet) index.getTablet(tabletId);
                    if (tablet == null) {
                        continue;
                    }

                    Replica replica = tablet.getReplicaByBackendId(backendId);
                    if (replica == null) {
                        continue;
                    }

                    DiskInfo diskInfo = hashToDiskInfo.get(replica.getPathHash());
                    if (diskInfo == null) {
                        LOG.warn("disk of path hash {} does not exist, delete tablet {} on backend {} from meta",
                                replica.getPathHash(), tabletId, backendId);
                    } else if (diskInfo.getState() != DiskInfo.DiskState.ONLINE) {
                        LOG.warn("disk of path hash {} not available, delete tablet {} on backend {} from meta",
                                replica.getPathHash(), tabletId, backendId);
                    }

                    ReplicaState state = replica.getState();
                    if (state == ReplicaState.NORMAL || state == ReplicaState.SCHEMA_CHANGE
                            || state == ReplicaState.DECOMMISSION) {
                        // if state is PENDING / ROLLUP / CLONE
                        // it's normal that the replica is not created in BE but exists in meta.
                        // so we do not delete it.
                        List<Replica> replicas = tablet.getImmutableReplicas();
                        if (replicas.size() <= 1) {
                            LOG.debug("backend [{}] invalid situation. tablet[{}] has few replica[{}], "
                                            + "replica num setting is [{}]",
                                    backendId, tabletId, replicas.size(), replicationNum);
                            // there is a replica in FE, but not in BE and there is only one replica in this tablet
                            // in this case, it means data is lost.
                            // should generate a create replica request to BE to create a replica forcibly.
                            if (replicas.size() == 1) {
                                if (Config.recover_with_empty_tablet) {
                                    // only create this task if force recovery is true
                                    LOG.warn("tablet {} has only one replica {} on backend {}"
                                                    + " and it is lost. create an empty replica to recover it",
                                            tabletId, replica.getId(), backendId);
                                    MaterializedIndexMeta indexMeta = olapTable.getIndexMetaByMetaId(index.getMetaId());
                                    Set<ColumnId> bfColumns = olapTable.getBfColumnIds();
                                    double bfFpp = olapTable.getBfFpp();
                                    Set<ColumnId> zstdCompressionColumns = olapTable.getZstdCompressionColumnIds();
                                    TTabletSchema tabletSchema = SchemaInfo.newBuilder()
                                            .setId(indexMeta.getSchemaId())
                                            .setKeysType(indexMeta.getKeysType())
                                            .setShortKeyColumnCount(indexMeta.getShortKeyColumnCount())
                                            .setSchemaHash(indexMeta.getSchemaHash())
                                            .setVersion(indexMeta.getSchemaVersion())
                                            .setStorageType(olapTable.getStorageType())
                                            .addColumns(indexMeta.getSchema())
                                            .setBloomFilterColumnNames(bfColumns)
                                            .setBloomFilterFpp(bfFpp)
                                            .setZstdCompressionColumns(zstdCompressionColumns,
                                                    olapTable.getZstdCompressionPageSizes())
                                            .setIndexes(index.getMetaId() == olapTable.getBaseIndexMetaId() ?
                                                        olapTable.getCopiedIndexes() :
                                                        OlapTable.getIndexesBySchema(
                                                        olapTable.getCopiedIndexes(), indexMeta.getSchema()))
                                            .setSortKeyIndexes(indexMeta.getSortKeyIdxes())
                                            .setSortKeyUniqueIds(indexMeta.getSortKeyUniqueIds())
                                            .setPrimaryKeyEncodingType(olapTable.getPrimaryKeyEncodingType())
                                            .build().toTabletSchema();
                                    CreateReplicaTask task = CreateReplicaTask.newBuilder()
                                            .setNodeId(backendId)
                                            .setDbId(dbId)
                                            .setTableId(tableId)
                                            .setPartitionId(partitionId)
                                            .setIndexId(indexId)
                                            .setVersion(partition.getVisibleVersion())
                                            .setStorageMedium(TStorageMedium.HDD)
                                            .setEnablePersistentIndex(olapTable.enablePersistentIndex())
                                            .setPrimaryIndexCacheExpireSec(olapTable.primaryIndexCacheExpireSec())
                                            .setTabletType(TTabletType.TABLET_TYPE_DISK)
                                            .setCompressionType(olapTable.getCompressionType())
                                            .setCompressionLevel(olapTable.getCompressionLevel())
                                            .setRecoverySource(RecoverySource.REPORT)
                                            .setTabletSchema(tabletSchema)
                                            .build();
                                    createReplicaBatchTask.addTask(task);
                                } else {
                                    // just set this replica as bad
                                    if (!replica.isBad()) {
                                        BackendTabletsInfo tabletsInfo = new BackendTabletsInfo(backendId);
                                        tabletsInfo.setBad(true);
                                        // Use partition.getParentId() instead of partitionId (physicalPartitionId)
                                        // because replayBackendTabletsInfo expects parent partition id
                                        ReplicaPersistInfo replicaPersistInfo = ReplicaPersistInfo.createForReport(
                                                dbId, tableId, partition.getParentId(), indexId, tabletId, backendId,
                                                replica.getId());
                                        tabletsInfo.addReplicaInfo(replicaPersistInfo);
                                        GlobalStateMgr.getCurrentState().getEditLog().logBackendTabletsInfo(
                                                tabletsInfo,
                                                wal -> {
                                                    replica.setBad(true);
                                                    LOG.warn("tablet {} has only one replica {} on backend {}"
                                                                    + " and it is lost, set it as bad",
                                                            tabletId, replica.getId(), backendId);
                                                });
                                    }
                                }
                            } else {
                                LOG.error("invalid situation. tablet[{}] is empty", tabletId);
                            }
                            continue;
                        }

                        // Defer the meta delete to next tablet report, see `Replica.deferReplicaDeleteToNextReport`
                        // for details.
                        if (replica.getDeferReplicaDeleteToNextReport()) {
                            replica.setDeferReplicaDeleteToNextReport(false);
                            continue;
                        }

                        deleteCounter++;
                        deleteTablets.add(tablet);
                        replicaPersistInfoList.add(ReplicaPersistInfo.createForDelete(
                                dbId, tableId, partitionId, indexId, tabletId, backendId));
                        LOG.warn("delete replica[{}] with state[{}] in tablet[{}] from meta. backend[{}]," +
                                        " report version: {}, current report version: {}",
                                replica.getId(), replica.getState().name(), tabletId, backendId, backendReportVersion,
                                currentBackendReportVersion);
                    }
                } // end for tabletMetas
                LOG.info("delete {} replica(s) from globalStateMgr in db[{}] table[{}]", deleteCounter, dbId, tableId);
            } finally {
                if (locked) {
                    locker.unLockTableWithIntensiveDbLock(dbId, tableId, LockType.WRITE);
                }
            }
        } // end for (db, table) cells

        if (!deleteTablets.isEmpty()) {
            // no need to be protected by db lock, if the related meta is dropped, the replay code will ignore that tablet
            List<Long> tabletIds = deleteTablets.stream().map(Tablet::getId).toList();
            GlobalStateMgr.getCurrentState().getEditLog().logBatchDeleteReplica(
                    new BatchDeleteReplicaInfo(backendId, tabletIds, replicaPersistInfoList),
                    wal -> {
                        for (LocalTablet tablet : deleteTablets) {
                            tablet.deleteReplicaByBackendId(backendId);
                            // remove replica related tasks
                            AgentTaskQueue.removeReplicaRelatedTasks(backendId, tablet.getId());
                        }
                    });
        }

        if (Config.recover_with_empty_tablet && createReplicaBatchTask.getTaskNum() > 0) {
            // must add to queue, so that when task finish report, the task can be found in queue.
            // the task will be eventually removed from queue by task report, so no need to worry
            // about the residuals.
            AgentTaskQueue.addBatchTask(createReplicaBatchTask);
            AgentTaskExecutor.submit(createReplicaBatchTask);
        }
    }

    private static void addDropReplicaTask(AgentBatchTask batchTask, long backendId,
                                           long tabletId, int schemaHash, boolean force) {
        DropReplicaTask task =
                new DropReplicaTask(backendId, tabletId, schemaHash, force);
        batchTask.addTask(task);
    }

    @VisibleForTesting
    public static boolean checkReadyToBeDropped(long tabletId, long backendId) {
        Long time = TABLET_TO_DROP_TIME.get(tabletId, backendId);
        long currentTimeMs = System.currentTimeMillis();
        if (time == null) {
            TABLET_TO_DROP_TIME.put(tabletId, backendId,
                    currentTimeMs + Config.tablet_report_drop_tablet_delay_sec * 1000);
        } else {
            boolean ready = currentTimeMs > time;
            if (ready) {
                // clean the map
                TABLET_TO_DROP_TIME.remove(tabletId, backendId);
                return true;
            }
        }

        return false;
    }

    private static void deleteFromBackend(Map<Long, TTablet> backendTablets,
                                          Set<Long> foundTabletsWithValidSchema,
                                          long backendId) {
        int deleteFromBackendCounter = 0;
        int addToMetaCounter = 0;
        int maxTaskSendPerBe = Config.max_agent_tasks_send_per_be;
        AgentBatchTask batchTask = new AgentBatchTask();
        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        for (Long tabletId : backendTablets.keySet()) {
            TabletMeta tabletMeta = invertedIndex.getTabletMeta(tabletId);
            if (tabletMeta == null && maxTaskSendPerBe > 0) {
                if (!checkReadyToBeDropped(tabletId, backendId)) {
                    continue;
                }
                // We need to clean these ghost tablets from current backend, or else it will
                // continue to report them to FE forever and add some processing overhead(the tablet report
                // process is protected with DB S lock).
                addDropReplicaTask(batchTask, backendId, tabletId,
                        -1 /* Unknown schema hash */, invertedIndex.tabletForceDelete(tabletId, backendId));
                LOG.debug("delete tablet[{}] from backend[{}] because not found in meta", tabletId, backendId);
                if (!FeConstants.runningUnitTest) {
                    invertedIndex.eraseTabletForceDelete(tabletId, backendId);
                }
                ++deleteFromBackendCounter;
                --maxTaskSendPerBe;
                continue;
            }

            if (tabletMeta != null && tabletMeta.isLakeTablet()) {
                continue;
            }

            TTablet backendTablet = backendTablets.get(tabletId);
            for (TTabletInfo backendTabletInfo : backendTablet.getTablet_infos()) {
                boolean needDelete = false;
                String errorMsgAddingReplica = null;
                if (!foundTabletsWithValidSchema.contains(tabletId)) {
                    if (isBackendReplicaHealthy(backendTabletInfo)) {
                        // if this tablet is not in meta. try adding it.
                        // if add failed. delete this tablet from backend.
                        try {
                            addReplica(tabletId, backendTabletInfo, backendId);
                            // update counter
                            ++addToMetaCounter;
                        } catch (MetaNotFoundException e) {
                            // Enough replica causing replica add failed should be treated as a normal
                            // case to avoid too many useless warning logs. This will happen when a clone task
                            // finished for decommission or balance, and the redundant replica has been deleted
                            // from some BE, but the BE's tablet report doesn't see this deletion and still report
                            // the deleted tablet info to FE.
                            if (e.getInternalErrorCode() != InternalErrorCode.REPLICA_ENOUGH_ERR) {
                                LOG.debug("failed add to meta. tablet[{}], backend[{}]. {}",
                                        tabletId, backendId, e.getMessage());
                            }
                            errorMsgAddingReplica = e.getMessage();
                            needDelete = true;
                        }
                    } else {
                        needDelete = true;
                    }
                }

                if (needDelete && maxTaskSendPerBe > 0) {
                    // drop replica
                    String reason = "invalid meta, " +
                            (errorMsgAddingReplica != null ? errorMsgAddingReplica : "replica unhealthy");
                    addDropReplicaTask(batchTask, backendId, tabletId, backendTabletInfo.getSchema_hash(),
                            true);
                    LOG.info("delete tablet[{}] from backend[{}] because {}", tabletId, backendId, reason);
                    ++deleteFromBackendCounter;
                    --maxTaskSendPerBe;
                }
            } // end for tabletInfos
        } // end for backendTabletIds

        AgentTaskExecutor.submit(batchTask);

        if (deleteFromBackendCounter != 0 || addToMetaCounter != 0) {
            LOG.info("delete {} tablet(s), add {} replica(s) to meta, backend[{}]",
                    deleteFromBackendCounter, addToMetaCounter, backendId);
        }
    }

    // replica is used and no version missing
    private static boolean isBackendReplicaHealthy(TTabletInfo backendTabletInfo) {
        if (backendTabletInfo.isSetUsed() && !backendTabletInfo.isUsed()) {
            return false;
        }
        if (backendTabletInfo.isSetVersion_miss() && backendTabletInfo.isVersion_miss()) {
            return false;
        }
        return true;
    }

    public static boolean migrateTablet(Database db, OlapTable tbl, long physicalPartitionId, long indexId, long tabletId) {
        if (tbl.getKeysType() != KeysType.PRIMARY_KEYS) {
            return true;
        }

        final SystemInfoService currentSystemInfo = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
        List<Backend> backends = currentSystemInfo.getBackends();
        long maxLastSuccessReportTabletsTime = -1L;

        for (Backend be : backends) {
            maxLastSuccessReportTabletsTime = Math.max(
                    maxLastSuccessReportTabletsTime, be.getBackendStatus().lastSuccessReportTabletsTimeMs);
        }

        Locker locker = new Locker();
        locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(tbl.getId()), LockType.READ);
        try {
            PhysicalPartition physicalPartition = tbl.getPhysicalPartition(physicalPartitionId);
            if (physicalPartition == null || physicalPartition.getVisibleVersionTime() > maxLastSuccessReportTabletsTime) {
                // partition is null or tablet report has not been updated, unmigratable
                return false;
            }
            MaterializedIndex idx = physicalPartition.getIndex(indexId);
            if (idx == null) {
                // index is null, unmigratable
                return false;
            }

            LocalTablet tablet = (LocalTablet) idx.getTablet(tabletId);
            // get max rowset creation time for all replica of the tablet
            long maxRowsetCreationTime = -1L;
            for (Replica replica : tablet.getImmutableReplicas()) {
                maxRowsetCreationTime = Math.max(maxRowsetCreationTime, replica.getMaxRowsetCreationTime());
            }

            // get negative max rowset creation time or too close to the max rowset creation time, unmigratable
            if (maxRowsetCreationTime < 0 || System.currentTimeMillis() - maxRowsetCreationTime * 1000 <=
                    Config.primary_key_disk_schedule_time * 1000) {
                LOG.warn("primary key tablet {} can not be migrated, " +
                                "because the creation time of the latest row set is less than {} seconds than the current time",
                        tablet.getId(), Config.primary_key_disk_schedule_time);
                return false;
            }

            return true;
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(tbl.getId()), LockType.READ);
        }
    }

    protected static void handleMigration(ListMultimap<TStorageMedium, Long> tabletMetaMigrationMap,
                                          long backendId) {
        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        AgentBatchTask batchTask = new AgentBatchTask();

        OUTER:
        for (TStorageMedium storageMedium : tabletMetaMigrationMap.keySet()) {
            List<Long> tabletIds = tabletMetaMigrationMap.get(storageMedium);
            List<TabletMeta> tabletMetaList = invertedIndex.getTabletMetaList(tabletIds);
            for (int i = 0; i < tabletMetaList.size(); i++) {
                long tabletId = tabletIds.get(i);
                TabletMeta tabletMeta = tabletMetaList.get(i);

                // 1. If size of tabletMigrationMap exceeds (Config.tablet_sched_max_migration_task_sent_once - running_tasks_on_be),
                // dot not send more tasks. The number of tasks running on BE cannot exceed Config.tablet_sched_max_migration_task_sent_once
                if (batchTask.getTaskNum() >=
                        Config.tablet_sched_max_migration_task_sent_once
                                - AgentTaskQueue.getTaskNum(backendId, TTaskType.STORAGE_MEDIUM_MIGRATE, false)) {
                    LOG.debug("size of tabletMigrationMap + size of running tasks on BE is bigger than {}",
                            Config.tablet_sched_max_migration_task_sent_once);
                    break OUTER;
                }

                // 2. If the task already running on BE, do not send again
                if (AgentTaskQueue.getTask(backendId, TTaskType.STORAGE_MEDIUM_MIGRATE, tabletId) != null) {
                    LOG.debug("migrate of tablet:{} is already running on BE", tabletId);
                    continue;
                }

                // 3. There are some limitations for primary table, details in migrateTablet()
                Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(tabletMeta.getDbId());
                if (db == null) {
                    continue;
                }
                OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                        .getTable(db.getId(), tabletMeta.getTableId());
                if (table == null) {
                    continue;
                }

                long partitionId = tabletMeta.getPhysicalPartitionId();
                long indexId = tabletMeta.getIndexId();
                long indexMetaId = -1L;

                if (!migrateTablet(db, table, partitionId, indexId, tabletId)) {
                    continue;
                }

                boolean needRebuildPkIndex = false;
                Locker locker = new Locker();
                locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(table.getId()), LockType.READ);
                try {
                    PhysicalPartition physicalPartition = table.getPhysicalPartition(tabletMeta.getPhysicalPartitionId());
                    if (physicalPartition == null) {
                        continue;
                    }

                    MaterializedIndex index = physicalPartition.getIndex(indexId);
                    if (index == null) {
                        continue;
                    }

                    indexMetaId = index.getMetaId();
                    needRebuildPkIndex = table.getKeysType() == KeysType.PRIMARY_KEYS
                            && System.currentTimeMillis() - physicalPartition.getVisibleVersionTime()
                                < Config.tablet_sched_pk_index_rebuild_threshold_seconds * 1000;
                } finally {
                    locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(table.getId()), LockType.READ);
                }

                // always get old schema hash(as effective one)
                int schemaHash = table.getSchemaHashByIndexMetaId(indexMetaId);

                StorageMediaMigrationTask task = new StorageMediaMigrationTask(backendId, tabletId, schemaHash,
                        storageMedium, needRebuildPkIndex);
                batchTask.addTask(task);
            }
        }

        AgentTaskQueue.addBatchTask(batchTask);
        AgentTaskExecutor.submit(batchTask);
    }

    private static void handleRepublishVersionInfo(
            Map<Long, Map<Long, Map<Long, TPartitionVersionInfo>>> transactionsToPublish,
            Map<Long, Long> transactionsToCommitTime,
            long backendId) {
        AgentBatchTask batchTask = new AgentBatchTask();
        long createPublishVersionTaskTime = System.currentTimeMillis();
        for (Long dbId : transactionsToPublish.keySet()) {
            Map<Long, Map<Long, TPartitionVersionInfo>> map = transactionsToPublish.get(dbId);
            for (long txnId : map.keySet()) {
                long commitTime = transactionsToCommitTime.get(txnId);
                Optional<Long> gtid = map.values().stream().flatMap(m -> m.values().stream()).map(info -> info.gtid).findFirst();
                // A version overwrite has to be published as one again.
                TransactionState txnState =
                        GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getTransactionState(dbId, txnId);
                PublishVersionTask task =
                        new PublishVersionTask(backendId, txnId, gtid.orElse((long) 0), dbId, commitTime,
                                map.get(txnId).values().stream().collect(Collectors.toList()), null, null,
                                createPublishVersionTaskTime, null,
                                Config.enable_sync_publish, TransactionType.TXN_NORMAL,
                                txnState != null && txnState.isVersionOverwrite());
                batchTask.addTask(task);
                // add to AgentTaskQueue for handling finish report.
                AgentTaskQueue.addTask(task);
            }
        }
        AgentTaskExecutor.submit(batchTask);
    }

    protected static void handleRecoverTablet(ListMultimap<Long, Long> tabletRecoveryMap,
                                            Map<Long, TTablet> backendTablets, long backendId) {
        if (tabletRecoveryMap.isEmpty()) {
            return;
        }

        // print a warning log here to indicate the exceptions on the backend
        LOG.warn("find {} tablets on backend {} which is bad or misses versions that need clone or force recovery",
                tabletRecoveryMap.size(), backendId);

        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        BackendTabletsInfo backendTabletsInfo = new BackendTabletsInfo(backendId);
        backendTabletsInfo.setBad(true);
        List<Replica> badReplicas = new ArrayList<>();
        for (Long dbId : tabletRecoveryMap.keySet()) {
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
            if (db == null) {
                continue;
            }
            Locker locker = new Locker();
            locker.lockDatabase(db.getId(), LockType.WRITE);
            try {
                List<Long> tabletIds = tabletRecoveryMap.get(dbId);
                List<TabletMeta> tabletMetaList = invertedIndex.getTabletMetaList(tabletIds);
                for (int i = 0; i < tabletMetaList.size(); i++) {
                    TabletMeta tabletMeta = tabletMetaList.get(i);
                    if (tabletMeta == TabletInvertedIndex.NOT_EXIST_TABLET_META) {
                        continue;
                    }
                    long tabletId = tabletIds.get(i);
                    long tableId = tabletMeta.getTableId();
                    OlapTable olapTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                            .getTable(db.getId(), tableId);
                    if (olapTable == null) {
                        continue;
                    }

                    long partitionId = tabletMeta.getPhysicalPartitionId();
                    PhysicalPartition partition = olapTable.getPhysicalPartition(partitionId);
                    if (partition == null) {
                        continue;
                    }

                    long indexId = tabletMeta.getIndexId();
                    MaterializedIndex index = partition.getIndex(indexId);
                    if (index == null) {
                        continue;
                    }

                    LocalTablet tablet = (LocalTablet) index.getTablet(tabletId);
                    if (tablet == null) {
                        continue;
                    }

                    Replica replica = tablet.getReplicaByBackendId(backendId);
                    if (replica == null) {
                        continue;
                    }

                    if (!replica.isBad()) {
                        badReplicas.add(replica);
                        // Use partition.getParentId() instead of partitionId (physicalPartitionId)
                        // because replayBackendTabletsInfo expects parent partition id
                        ReplicaPersistInfo replicaPersistInfo = ReplicaPersistInfo.createForReport(
                                dbId, tableId, partition.getParentId(), indexId, tabletId, backendId, replica.getId());
                        backendTabletsInfo.addReplicaInfo(replicaPersistInfo);
                    }
                }
            } finally {
                locker.unLockDatabase(db.getId(), LockType.WRITE);
            }
        } // end for recovery map

        if (!badReplicas.isEmpty()) {
            // need to write edit log the sync the bad info to other FEs
            GlobalStateMgr.getCurrentState().getEditLog().logBackendTabletsInfo(backendTabletsInfo, wal -> {
                for (int i = 0; i < badReplicas.size(); i++) {
                    Replica replica = badReplicas.get(i);
                    replica.setBad(true);
                    long tabletId = backendTabletsInfo.getReplicaPersistInfos().get(i).getTabletId();
                    LOG.warn("set bad for replica {} of tablet {} on backend {}",
                            replica.getId(), tabletId, backendId);
                }
            });
        }
    }

    private static void handleSetTabletPartitionId(long backendId, Set<Long> tabletWithoutPartitionId) {
        if (!tabletWithoutPartitionId.isEmpty()) {
            LOG.info("find [{}] tablets without partition id, try to set them", tabletWithoutPartitionId.size());
        }
        if (tabletWithoutPartitionId.isEmpty()) {
            return;
        }
        AgentBatchTask batchTask = new AgentBatchTask();
        TabletMetadataUpdateAgentTask task = TabletMetadataUpdateAgentTaskFactory
                .createPartitionIdUpdateTask(backendId, tabletWithoutPartitionId);
        batchTask.addTask(task);
        AgentTaskExecutor.submit(batchTask);
    }

    public static void testHandleSetTabletEnablePersistentIndex(long backendId, Map<Long, TTablet> backendTablets) {
        handleSetTabletEnablePersistentIndex(backendId, backendTablets);
    }

    public static void testHandleSetTabletBinlogConfig(long backendId, Map<Long, TTablet> backendTablets) {
        handleSetTabletBinlogConfig(backendId, backendTablets);
    }

    public static void testHandleSetTabletFlatJsonConfig(long backendId, Map<Long, TTablet> backendTablets) {
        handleSetTabletFlatJsonConfig(backendId, backendTablets);
    }

    private static void handleSetTabletEnablePersistentIndex(long backendId, Map<Long, TTablet> backendTablets) {
        List<Pair<Long, Boolean>> tabletToEnablePersistentIndex = Lists.newArrayList();

        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        for (TTablet backendTablet : backendTablets.values()) {
            for (TTabletInfo tabletInfo : backendTablet.tablet_infos) {
                if (!tabletInfo.isSetEnable_persistent_index()) {
                    continue;
                }
                long tabletId = tabletInfo.getTablet_id();
                boolean beEnablePersistentIndex = tabletInfo.enable_persistent_index;
                TabletMeta tabletMeta = invertedIndex.getTabletMeta(tabletId);
                long dbId = tabletMeta != null ? tabletMeta.getDbId() : TabletInvertedIndex.NOT_EXIST_VALUE;
                long tableId = tabletMeta != null ? tabletMeta.getTableId() : TabletInvertedIndex.NOT_EXIST_VALUE;

                Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
                if (db == null) {
                    continue;
                }

                OlapTable olapTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                        .getTable(db.getId(), tableId);
                if (olapTable == null) {
                    continue;
                }

                Locker locker = new Locker();
                locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.READ);
                try {
                    boolean feEnablePersistentIndex = olapTable.enablePersistentIndex();
                    if (beEnablePersistentIndex != feEnablePersistentIndex) {
                        tabletToEnablePersistentIndex.add(new Pair<>(tabletId, feEnablePersistentIndex));
                    }
                } finally {
                    locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.READ);
                }
            }
        }

        if (!tabletToEnablePersistentIndex.isEmpty()) {
            LOG.info("find [{}] tablet(s) which need to be set with persistent index enabled",
                    tabletToEnablePersistentIndex.size());
            AgentBatchTask batchTask = new AgentBatchTask();
            TabletMetadataUpdateAgentTask task = TabletMetadataUpdateAgentTaskFactory
                    .createEnablePersistentIndexUpdateTask(backendId, tabletToEnablePersistentIndex);
            batchTask.addTask(task);
            if (FeConstants.runningUnitTest) {
                AgentTaskExecutor.submit(batchTask);
            }
        }
    }

    public static void testHandleSetPrimaryIndexCacheExpireSec(long backendId, Map<Long, TTablet> backendTablets) {
        handleSetPrimaryIndexCacheExpireSec(backendId, backendTablets);
    }

    private static void handleSetPrimaryIndexCacheExpireSec(long backendId, Map<Long, TTablet> backendTablets) {
        List<Pair<Long, Integer>> tabletToPrimaryCacheExpireSec = Lists.newArrayList();

        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        for (TTablet backendTablet : backendTablets.values()) {
            for (TTabletInfo tabletInfo : backendTablet.tablet_infos) {
                if (!tabletInfo.isSetPrimary_index_cache_expire_sec()) {
                    continue;
                }
                long tabletId = tabletInfo.getTablet_id();
                int bePrimaryIndexCacheExpireSec = tabletInfo.primary_index_cache_expire_sec;
                TabletMeta tabletMeta = invertedIndex.getTabletMeta(tabletId);
                long dbId = tabletMeta != null ? tabletMeta.getDbId() : TabletInvertedIndex.NOT_EXIST_VALUE;
                long tableId = tabletMeta != null ? tabletMeta.getTableId() : TabletInvertedIndex.NOT_EXIST_VALUE;

                Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
                if (db == null) {
                    continue;
                }

                OlapTable olapTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                        .getTable(db.getId(), tableId);
                if (olapTable == null) {
                    continue;
                }
                Locker locker = new Locker();
                locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.READ);
                try {
                    int fePrimaryIndexCacheExpireSec = olapTable.primaryIndexCacheExpireSec();
                    if (bePrimaryIndexCacheExpireSec != fePrimaryIndexCacheExpireSec) {
                        tabletToPrimaryCacheExpireSec.add(new Pair<>(tabletId, fePrimaryIndexCacheExpireSec));
                    }
                } finally {
                    locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.READ);
                }
            }
        }

        if (!tabletToPrimaryCacheExpireSec.isEmpty()) {
            LOG.info("find [{}] tablet(s) which need to be set primary index cache expire sec",
                    tabletToPrimaryCacheExpireSec.size());
            AgentBatchTask batchTask = new AgentBatchTask();
            TabletMetadataUpdateAgentTask task = TabletMetadataUpdateAgentTaskFactory
                    .createPrimaryIndexCacheExpireTimeUpdateTask(backendId, tabletToPrimaryCacheExpireSec);
            batchTask.addTask(task);
            if (!FeConstants.runningUnitTest) {
                AgentTaskExecutor.submit(batchTask);
            }
        }
    }

    public static void testHandleUpdateTableSchema(long backendId, Map<Long, TTablet> backendTablets) {
        handleUpdateTableSchema(backendId, backendTablets);
    }

    private static void handleUpdateTableSchema(long backendId, Map<Long, TTablet> backendTablets) {
        Table<Long, Long, List<Long>> tableToIndexTabletMap = HashBasedTable.create();
        Map<Long, Long> tableToDb = Maps.newHashMap();

        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        // split tablets by db, table and index
        for (TTablet backendTablet : backendTablets.values()) {
            for (TTabletInfo tabletInfo : backendTablet.tablet_infos) {
                if (!tabletInfo.isSetTablet_schema_version()) {
                    continue;
                }
                long tabletId = tabletInfo.getTablet_id();
                TabletMeta tabletMeta = invertedIndex.getTabletMeta(tabletId);
                if (tabletMeta == null) {
                    continue;
                }

                long dbId = tabletMeta.getDbId();
                long tableId = tabletMeta.getTableId();
                long physicalPartitionId = tabletMeta.getPhysicalPartitionId();
                long indexId = tabletMeta.getIndexId();

                Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
                if (db == null) {
                    continue;
                }

                OlapTable olapTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                        .getTable(db.getId(), tableId);
                if (olapTable == null) {
                    continue;
                }

                Locker locker = new Locker();
                locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.READ);
                try {
                    if (olapTable.getMaxColUniqueId() <= Column.COLUMN_UNIQUE_ID_INIT_VALUE) {
                        continue;
                    }

                    PhysicalPartition physicalPartition = olapTable.getPhysicalPartition(physicalPartitionId);
                    if (physicalPartition == null) {
                        continue;
                    }

                    MaterializedIndex index = physicalPartition.getIndex(indexId);
                    if (index == null) {
                        continue;
                    }

                    long indexMetaId = index.getMetaId();

                    MaterializedIndexMeta indexMeta = olapTable.getIndexMetaByMetaId(indexMetaId);
                    if (indexMeta == null) {
                        continue;
                    }
                    int schemaVersion = tabletInfo.tablet_schema_version;
                    int latestSchemaVersion = indexMeta.getSchemaVersion();
                    if (schemaVersion < latestSchemaVersion) {
                        List<Long> tabletsList = tableToIndexTabletMap.get(tableId, indexMetaId);
                        if (tabletsList != null) {
                            tabletsList.add(Long.valueOf(tabletId));
                        } else {
                            tabletsList = Lists.newArrayList();
                            tabletsList.add(Long.valueOf(tabletId));
                            tableToIndexTabletMap.put(tableId, indexMetaId, tabletsList);
                        }
                        tableToDb.put(tableId, dbId);
                    }
                } finally {
                    locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.READ);
                }
            }
        }

        // create AgentBatch Task
        AgentBatchTask updateSchemaBatchTask = new AgentBatchTask();
        for (Table.Cell<Long, Long, List<Long>> cell : tableToIndexTabletMap.cellSet()) {
            Long tableId = cell.getRowKey();
            Long indexMetaId = cell.getColumnKey();
            List<Long> tablets = cell.getValue();
            Long dbId = tableToDb.get(tableId);

            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
            if (db == null) {
                continue;
            }

            OlapTable olapTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
            if (olapTable == null) {
                continue;
            }
            Locker locker = new Locker();
            locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.READ);
            try {
                MaterializedIndexMeta indexMeta = olapTable.getIndexMetaByMetaId(indexMetaId);
                if (indexMeta == null) {
                    continue;
                }

                // Atomically reserve the slot for this backend to prevent sending too many tasks.
                // The check-then-reserve is a single atomic operation, so two senders running
                // concurrently under the shared READ lock cannot both observe "no task" and both
                // enqueue a duplicate task. If a task is already in flight, skip this backend.
                if (!indexMeta.addUpdateSchemaBackendIfAbsent(backendId)) {
                    continue;
                }

                try {
                    List<TColumn> columnsDesc = Lists.newArrayList();
                    List<Integer> columnSortKeyUids = Lists.newArrayList();

                    for (Column column : indexMeta.getSchema()) {
                        TColumn tColumn = column.toThrift();
                        tColumn.setColumn_name(column.getColumnId().getId());
                        column.setIndexFlag(tColumn, olapTable.getIndexes(), olapTable.getBfColumnIds(),
                                olapTable.getZstdCompressionColumnIds(), olapTable.getZstdCompressionPageSizes());
                        columnsDesc.add(tColumn);
                    }
                    if (indexMeta.getSortKeyUniqueIds() != null) {
                        columnSortKeyUids.addAll(indexMeta.getSortKeyUniqueIds());
                    }
                    TOlapTableColumnParam columnParam = new TOlapTableColumnParam(columnsDesc, columnSortKeyUids,
                            indexMeta.getShortKeyColumnCount());

                    UpdateSchemaTask task = new UpdateSchemaTask(backendId, db.getId(), olapTable.getId(),
                            indexMetaId, tablets, indexMeta.getSchemaId(), indexMeta.getSchemaVersion(),
                            columnParam);
                    updateSchemaBatchTask.addTask(task);
                } catch (RuntimeException e) {
                    // Reservation happened before the task was built/enqueued, so release it on
                    // failure. Otherwise this backend would stay marked forever (the finish RPC
                    // only clears it after a task actually completes) and no future UPDATE_SCHEMA
                    // task would ever be sent for it.
                    indexMeta.removeUpdateSchemaBackend(backendId);
                    throw e;
                }
            } finally {
                locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.READ);
            }
        }
        // send agent batch task
        if (updateSchemaBatchTask.getTaskNum() > 0) {
            for (AgentTask task : updateSchemaBatchTask.getAllTasks()) {
                AgentTaskQueue.addTask(task);
            }
            AgentTaskExecutor.submit(updateSchemaBatchTask);
        }

    }

    private static void handleSetTabletBinlogConfig(long backendId, Map<Long, TTablet> backendTablets) {
        List<Pair<Long, BinlogConfig>> tabletToBinlogConfig = Lists.newArrayList();

        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        for (TTablet backendTablet : backendTablets.values()) {
            for (TTabletInfo tabletInfo : backendTablet.tablet_infos) {
                if (!tabletInfo.isSetBinlog_config_version()) {
                    continue;
                }
                long tabletId = tabletInfo.getTablet_id();
                long beBinlogConfigVersion = tabletInfo.binlog_config_version;
                TabletMeta tabletMeta = invertedIndex.getTabletMeta(tabletId);
                long dbId = tabletMeta != null ? tabletMeta.getDbId() : TabletInvertedIndex.NOT_EXIST_VALUE;
                long tableId = tabletMeta != null ? tabletMeta.getTableId() : TabletInvertedIndex.NOT_EXIST_VALUE;

                Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
                if (db == null) {
                    continue;
                }

                boolean needToCheck = false;
                OlapTable olapTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                        .getTable(db.getId(), tableId);
                if (olapTable == null) {
                    continue;
                }
                Locker locker = new Locker();
                locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.READ);
                try {
                    BinlogConfig binlogConfig = olapTable.getCurBinlogConfig();
                    // backward compatible
                    if (binlogConfig == null) {
                        continue;
                    }
                    Long feBinlogConfigVersion = binlogConfig.getVersion();
                    if (beBinlogConfigVersion < feBinlogConfigVersion) {
                        tabletToBinlogConfig.add(new Pair<>(tabletId, olapTable.getCurBinlogConfig()));
                    } else if (beBinlogConfigVersion == feBinlogConfigVersion) {
                        if (olapTable.isBinlogEnabled() && olapTable.getBinlogAvailableVersion().isEmpty()) {
                            // not to check here is that the function may need to get the write db lock
                            needToCheck = true;
                        }
                    } else {
                        LOG.warn("table {} binlog config version of tabletId: {}, BeId: {}, is {} " +
                                        "greater than version of FE, which is {}", olapTable.getName(), tabletId, backendId,
                                beBinlogConfigVersion, feBinlogConfigVersion);
                    }
                } finally {
                    locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.READ);
                }

                if (needToCheck) {
                    GlobalStateMgr.getCurrentState().getBinlogManager().checkAndSetBinlogAvailableVersion(db,
                            olapTable, tabletId, backendId);
                }
            }
        }

        LOG.debug("find [{}] tablets need set binlog config ", tabletToBinlogConfig.size());
        if (!tabletToBinlogConfig.isEmpty()) {
            AgentBatchTask batchTask = new AgentBatchTask();
            TabletMetadataUpdateAgentTask task = TabletMetadataUpdateAgentTaskFactory.createBinlogConfigUpdateTask(
                    backendId, tabletToBinlogConfig);
            batchTask.addTask(task);
            AgentTaskExecutor.submit(batchTask);
        }
    }

    private static void handleSetTabletFlatJsonConfig(long backendId, Map<Long, TTablet> backendTablets) {
        List<Pair<Long, FlatJsonConfig>> tabletToFlatJsonConfig = Lists.newArrayList();

        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        for (TTablet backendTablet : backendTablets.values()) {
            for (TTabletInfo tabletInfo : backendTablet.tablet_infos) {
                long tabletId = tabletInfo.getTablet_id();
                // A missing version means the tablet has no flat_json config at all (the BE only
                // reports the field when a config exists). Map it below any real version — real
                // versions start at 0 for CREATE-time configs — so such tablets get reconciled
                // even when the FE-side config was never bumped by an ALTER.
                long beFlatJsonConfigVersion =
                        tabletInfo.isSetFlat_json_config_version() ? tabletInfo.flat_json_config_version : -1;
                TabletMeta tabletMeta = invertedIndex.getTabletMeta(tabletId);
                long dbId = tabletMeta != null ? tabletMeta.getDbId() : TabletInvertedIndex.NOT_EXIST_VALUE;
                long tableId = tabletMeta != null ? tabletMeta.getTableId() : TabletInvertedIndex.NOT_EXIST_VALUE;

                Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
                if (db == null) {
                    continue;
                }

                OlapTable olapTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                        .getTable(db.getId(), tableId);
                if (olapTable == null) {
                    continue;
                }
                // Skip non-flat_json tables before locking so the report hot path avoids a per-tablet
                // lock for them (cf. handleSetTabletBinlogConfig); the version compare stays under the lock.
                if (!olapTable.containsFlatJsonConfig()) {
                    continue;
                }
                Locker locker = new Locker();
                locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.READ);
                try {
                    FlatJsonConfig flatJsonConfig = olapTable.getFlatJsonConfig();
                    if (flatJsonConfig == null) {
                        // flat_json could have been removed between the lock-free check and the lock.
                        continue;
                    }
                    long feFlatJsonConfigVersion = flatJsonConfig.getVersion();
                    if (beFlatJsonConfigVersion < feFlatJsonConfigVersion) {
                        tabletToFlatJsonConfig.add(new Pair<>(tabletId, flatJsonConfig));
                    } else if (beFlatJsonConfigVersion > feFlatJsonConfigVersion) {
                        LOG.warn("table {} flat_json_config version of tabletId: {}, BeId: {}, is {} " +
                                        "greater than version of FE, which is {}",
                                olapTable.getName(), tabletId, backendId,
                                beFlatJsonConfigVersion, feFlatJsonConfigVersion);
                    }
                } finally {
                    locker.unLockTablesWithIntensiveDbLock(db.getId(),
                            Lists.newArrayList(olapTable.getId()), LockType.READ);
                }
            }
        }

        LOG.debug("find [{}] tablets need set flat_json_config", tabletToFlatJsonConfig.size());
        if (!tabletToFlatJsonConfig.isEmpty()) {
            AgentBatchTask batchTask = new AgentBatchTask();
            TabletMetadataUpdateAgentTask task = TabletMetadataUpdateAgentTaskFactory
                    .createFlatJsonConfigUpdateTask(backendId, tabletToFlatJsonConfig);
            batchTask.addTask(task);
            AgentTaskExecutor.submit(batchTask);
        }
    }

    private static void handleClearTransactions(ListMultimap<Long, Long> transactionsToClear, long backendId) {
        AgentBatchTask batchTask = new AgentBatchTask();
        for (Long transactionId : transactionsToClear.keySet()) {
            ClearTransactionTask clearTransactionTask = new ClearTransactionTask(backendId,
                    transactionId, transactionsToClear.get(transactionId), TransactionType.TXN_NORMAL);
            batchTask.addTask(clearTransactionTask);
        }

        AgentTaskExecutor.submit(batchTask);
    }

    private static void addReplica(long tabletId, TTabletInfo backendTabletInfo, long backendId)
            throws MetaNotFoundException {
        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        SystemInfoService infoService = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();

        TabletMeta tabletMeta = invertedIndex.getTabletMeta(tabletId);
        long dbId = tabletMeta != null ? tabletMeta.getDbId() : TabletInvertedIndex.NOT_EXIST_VALUE;
        long tableId = tabletMeta != null ? tabletMeta.getTableId() : TabletInvertedIndex.NOT_EXIST_VALUE;
        long physicalPartitionId = tabletMeta != null ? tabletMeta.getPhysicalPartitionId() : TabletInvertedIndex.NOT_EXIST_VALUE;
        long indexId = tabletMeta != null ? tabletMeta.getIndexId() : TabletInvertedIndex.NOT_EXIST_VALUE;

        int schemaHash = backendTabletInfo.getSchema_hash();
        long version = backendTabletInfo.getVersion();
        long minReadableVersion = backendTabletInfo.getMin_readable_version();
        long dataSize = backendTabletInfo.getData_size();
        long rowCount = backendTabletInfo.getRow_count();

        Database db = globalStateMgr.getLocalMetastore().getDbIncludeRecycleBin(dbId);
        if (db == null) {
            throw new MetaNotFoundException("db[" + dbId + "] does not exist");
        }
        OlapTable olapTable = (OlapTable) globalStateMgr.getLocalMetastore().getTableIncludeRecycleBin(db, tableId);
        if (olapTable == null) {
            throw new MetaNotFoundException("table[" + tableId + "] does not exist");
        }
        Locker locker = new Locker();
        locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.WRITE);
        try {
            PhysicalPartition partition = globalStateMgr.getLocalMetastore()
                    .getPhysicalPartitionIncludeRecycleBin(olapTable, physicalPartitionId);
            if (partition == null) {
                throw new MetaNotFoundException("physical partition[" + physicalPartitionId + "] does not exist");
            }

            if (globalStateMgr.getLocalMetastore().getPartitionIncludeRecycleBin(olapTable, partition.getParentId()) == null) {
                throw new MetaNotFoundException("partition[" + partition.getParentId() + "] does not exist");
            }
            short replicationNum =
                    globalStateMgr.getLocalMetastore()
                            .getReplicationNumIncludeRecycleBin(olapTable.getPartitionInfo(), partition.getParentId());
            if (replicationNum == (short) -1) {
                throw new MetaNotFoundException("invalid replication number of partition [" + partition.getParentId() + "]");
            }

            MaterializedIndex materializedIndex = partition.getIndex(indexId);
            if (materializedIndex == null) {
                throw new MetaNotFoundException("index[" + indexId + "] does not exist");
            }

            LocalTablet tablet = (LocalTablet) materializedIndex.getTablet(tabletId);
            if (tablet == null) {
                throw new MetaNotFoundException("tablet[" + tabletId + "] does not exist");
            }

            long visibleVersion = partition.getVisibleVersion();

            // check replica version
            if (version < visibleVersion) {
                throw new MetaNotFoundException(
                        String.format("version is invalid. tablet:%d < partitionVisible:%d replicas:%s", version,
                                visibleVersion, tablet.getReplicaInfos()));
            }

            // check schema hash
            if (schemaHash != olapTable.getSchemaHashByIndexMetaId(materializedIndex.getMetaId())) {
                throw new MetaNotFoundException("schema hash is diff[" + schemaHash + "-"
                        + olapTable.getSchemaHashByIndexMetaId(materializedIndex.getMetaId()) + "]");
            }

            // colocate table will delete Replica in meta when balancing,
            // but we need to rely on MetaNotFoundException to decide whether delete the tablet in backend.
            // delete tablet from backend if colocate tablet is healthy.
            ColocateTableIndex colocateTableIndex = GlobalStateMgr.getCurrentState().getColocateTableIndex();
            if (colocateTableIndex.isColocateTable(olapTable.getId())) {
                ColocateTableIndex.GroupId groupId = colocateTableIndex.getGroup(tableId);
                Preconditions.checkState(groupId != null);
                int tabletOrderIdx = materializedIndex.getTabletOrderIdx(tabletId);
                Preconditions.checkState(tabletOrderIdx != -1);
                Set<Long> backendsSet = colocateTableIndex.getTabletBackendsByGroup(groupId, tabletOrderIdx);
                TabletHealthStatus status =
                        TabletChecker.getColocateTabletHealthStatus(tablet, visibleVersion, replicationNum, backendsSet);
                if (status == TabletHealthStatus.HEALTHY) {
                    throw new MetaNotFoundException("colocate tablet [" + tabletId + "] is healthy");
                } else {
                    return;
                }
            }

            List<Long> aliveBeIdsInCluster = infoService.getBackendIds(true);
            Pair<TabletHealthStatus, TabletSchedCtx.Priority> status = TabletChecker.getTabletHealthStatusWithPriority(
                    tablet, infoService, visibleVersion, replicationNum, aliveBeIdsInCluster, olapTable.getLocation());

            if (status.first == TabletHealthStatus.VERSION_INCOMPLETE || status.first == TabletHealthStatus.REPLICA_MISSING) {
                long lastFailedVersion = -1L;

                boolean initPartitionCreateByOldVersionStarRocks =
                        partition.getVisibleVersion() == Partition.PARTITION_INIT_VERSION &&
                                version == 2;

                if (initPartitionCreateByOldVersionStarRocks) {
                    // For some partition created by old version's StarRocks
                    // The init partition's version in FE is (1-0), the tablet's version in BE is (2-0)
                    // If the BE report version is (2-0) and partition's version is (1-0),
                    // we should add the tablet to meta.
                } else if (version > partition.getNextVersion() - 1) {
                    // this is a fatal error
                    throw new MetaNotFoundException("version is invalid. tablet[" + version + "-" + "]"
                            + ", partition's max version [" + (partition.getNextVersion() - 1) + "]");
                } else if (version < partition.getCommittedVersion()) {
                    lastFailedVersion = partition.getCommittedVersion();
                }

                long replicaId = GlobalStateMgr.getCurrentState().getNextId();

                // write edit log
                ReplicaPersistInfo info = ReplicaPersistInfo.createForAdd(dbId, tableId, physicalPartitionId, indexId,
                        tabletId, backendId, replicaId,
                        version, schemaHash, dataSize, rowCount,
                        lastFailedVersion, version, minReadableVersion);

                Replica replica = new Replica(replicaId, backendId, version, schemaHash,
                        dataSize, rowCount, ReplicaState.NORMAL,
                        lastFailedVersion, version);
                GlobalStateMgr.getCurrentState().getEditLog().logAddReplica(info, wal -> {
                    tablet.addReplica(replica);
                });

                LOG.info("add replica[{}-{}] to globalStateMgr. backend:[{}] replicas: {}", tabletId, replicaId, backendId,
                        tablet.getReplicaInfos());
            } else {
                // replica is enough. check if this tablet is already in meta
                // (status changed between 'tabletReport()' and 'addReplica()')
                for (Replica replica : tablet.getImmutableReplicas()) {
                    if (replica.getBackendId() == backendId) {
                        // tablet is already in meta. return true
                        return;
                    }
                }
                throw new MetaNotFoundException(InternalErrorCode.REPLICA_ENOUGH_ERR,
                        "replica is enough[" + tablet.getImmutableReplicas().size() + "-" + replicationNum + "]");
            }
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.WRITE);
        }
    }

    public int getPendingTabletReportTaskCnt() {
        try (CloseableLock ignored = CloseableLock.lock(lock.readLock())) {
            Map<Long, ReportTask> tasks = pendingTaskMap.get(ReportType.TABLET_REPORT);
            return tasks == null ? 0 : tasks.size();
        }
    }

    public void putTabletReportTask(long beId, long reportVersion, Map<Long, TTablet> tablets) throws Exception {
        putToQueue(new ReportTask(beId, ReportType.TABLET_REPORT, tablets, reportVersion));
    }

    public int getReportQueueSize() {
        return reportQueue.size() + resourceReportQueue.size();
    }

    @Override
    public synchronized void start() {
        resourceReportDaemon.start();
        super.start();
    }

    @Override
    public void setStop() {
        super.setStop();
        resourceReportDaemon.setStop();
    }

    @Override
    protected void runAfterLeaseValid() throws InterruptedException {
        consumeOne(reportQueue, "report");
    }

    @Override
    protected void onStopped() {
        try (CloseableLock ignored = CloseableLock.lock(lock.writeLock())) {
            reportQueue.clear();
            resourceReportQueue.clear();
            for (Map<Long, ReportTask> taskMap : pendingTaskMap.values()) {
                taskMap.clear();
            }
            TABLET_TO_DROP_TIME.clear();
        }
        // Stop the nested resource-report consumer as part of this handler's own shutdown. Fire-and-
        // forget: its worker self-cleans in onStopped() and deregisters; the re-activation gate covers it.
        resourceReportDaemon.stopBestEffort();
    }

    /**
     * Process at most one queued report. Blocks up to one second waiting for work so that the outer
     * {@link LeaderDaemon} loop can re-check the leader lease promptly even when the queue is idle.
     * Propagates {@link InterruptedException} so {@link #setStop()} during demotion wakes us up.
     */
    private void consumeOne(BlockingQueue<Pair<Long, ReportType>> queue, String queueName)
            throws InterruptedException {
        Pair<Long, ReportType> pair = queue.poll(1, TimeUnit.SECONDS);
        if (pair == null) {
            return;
        }
        try {
            ReportTask task;
            try (CloseableLock ignored = CloseableLock.lock(lock.writeLock())) {
                // using the latest task
                task = pendingTaskMap.get(pair.second).get(pair.first);
                if (task == null) {
                    LOG.warn("pendingTaskMap not exists {}", pair.first);
                    return;
                }
                pendingTaskMap.get(task.type).remove(task.beId, task);
            }
            task.exec();
        } catch (Exception e) {
            LOG.warn("got exception when executing {} report", queueName, e);
        }
    }

    private class ResourceReportDaemon extends LeaderDaemon {
        public ResourceReportDaemon() {
            super("resource-report-handler", 0L);
        }

        @Override
        protected void runAfterLeaseValid() throws InterruptedException {
            consumeOne(resourceReportQueue, "resource");
        }
    }
}
