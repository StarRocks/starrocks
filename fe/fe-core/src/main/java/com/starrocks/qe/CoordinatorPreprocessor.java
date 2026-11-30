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

package com.starrocks.qe;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.starrocks.catalog.ResourceGroup;
import com.starrocks.catalog.ResourceGroupClassifier;
import com.starrocks.catalog.ResourceGroupMgr;
import com.starrocks.common.Config;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.lake.qe.scheduler.DefaultSharedDataWorkerProvider;
import com.starrocks.planner.DataPartition;
import com.starrocks.planner.DataSink;
import com.starrocks.planner.IcebergScanNode;
import com.starrocks.planner.PlanFragment;
import com.starrocks.planner.PlanFragmentId;
import com.starrocks.planner.ResultSink;
import com.starrocks.planner.ScanNode;
import com.starrocks.planner.TableFunctionTableSink;
import com.starrocks.qe.SessionVariableConstants.BlacklistBackupRoutingPolicy;
import com.starrocks.qe.scheduler.DefaultWorkerProvider;
import com.starrocks.qe.scheduler.LazyWorkerProvider;
import com.starrocks.qe.scheduler.SkipBlacklistWorkerProvider;
import com.starrocks.qe.scheduler.TFragmentInstanceFactory;
import com.starrocks.qe.scheduler.WorkerProvider;
import com.starrocks.qe.scheduler.assignment.FragmentAssignmentStrategyFactory;
import com.starrocks.qe.scheduler.dag.ExecutionDAG;
import com.starrocks.qe.scheduler.dag.ExecutionFragment;
import com.starrocks.qe.scheduler.dag.FragmentInstance;
import com.starrocks.qe.scheduler.dag.JobSpec;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.service.FrontendOptions;
import com.starrocks.sql.common.ErrorType;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.system.ComputeNode;
import com.starrocks.thrift.TDescriptorTable;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TQueryGlobals;
import com.starrocks.thrift.TResultSinkType;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.thrift.TWorkGroup;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

public class CoordinatorPreprocessor {
    private static final Logger LOG = LogManager.getLogger(CoordinatorPreprocessor.class);
    private static final String LOCAL_IP = FrontendOptions.getLocalHostAddress();
    public static final int BUCKET_ABSENT = 2147483647;

    static final DateTimeFormatter DATE_FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    private final TNetworkAddress coordAddress;
    private final ConnectContext connectContext;

    private final JobSpec jobSpec;
    private final boolean enablePhasedSchedule;
    private final ExecutionDAG executionDAG;

    private final WorkerProvider.Factory workerProviderFactory;
    private LazyWorkerProvider lazyWorkerProvider;

    private final FragmentAssignmentStrategyFactory fragmentAssignmentStrategyFactory;

    public CoordinatorPreprocessor(ConnectContext context, JobSpec jobSpec, boolean enablePhasedSchedule) {
        this.coordAddress = new TNetworkAddress(LOCAL_IP, Config.rpc_port);
        this.connectContext = Preconditions.checkNotNull(context);
        this.jobSpec = jobSpec;
        this.enablePhasedSchedule = enablePhasedSchedule;
        this.executionDAG = ExecutionDAG.build(jobSpec);
        workerProviderFactory = newWorkerProviderFactory();
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        this.lazyWorkerProvider = LazyWorkerProvider.of(() -> workerProviderFactory.captureAvailableWorkers(
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo(),
                sessionVariable.isPreferComputeNode(), sessionVariable.getUseComputeNodes(),
                sessionVariable.getComputationFragmentSchedulingPolicy(), jobSpec.getComputeResource()));

        this.fragmentAssignmentStrategyFactory = new FragmentAssignmentStrategyFactory(connectContext, jobSpec, executionDAG);

    }

    @VisibleForTesting
    CoordinatorPreprocessor(List<PlanFragment> fragments, List<ScanNode> scanNodes, ConnectContext context) {
        this.coordAddress = new TNetworkAddress(LOCAL_IP, Config.rpc_port);
        this.connectContext = context;
        this.jobSpec = JobSpec.Factory.mockJobSpec(connectContext, fragments, scanNodes);
        this.enablePhasedSchedule = false;
        this.executionDAG = ExecutionDAG.build(jobSpec);
        workerProviderFactory = newWorkerProviderFactory();

        SessionVariable sessionVariable = connectContext.getSessionVariable();
        this.lazyWorkerProvider = LazyWorkerProvider.of(() -> workerProviderFactory.captureAvailableWorkers(
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo(),
                sessionVariable.isPreferComputeNode(), sessionVariable.getUseComputeNodes(),
                sessionVariable.getComputationFragmentSchedulingPolicy(), jobSpec.getComputeResource()));

        Map<PlanFragmentId, PlanFragment> fragmentMap =
                fragments.stream().collect(Collectors.toMap(PlanFragment::getFragmentId, Function.identity()));
        for (ScanNode scan : scanNodes) {
            PlanFragmentId id = scan.getFragmentId();
            PlanFragment fragment = fragmentMap.get(id);
            if (fragment == null) {
                // Fake a fragment for this node
                fragment = new PlanFragment(id, scan, DataPartition.RANDOM);
                executionDAG.attachFragments(Collections.singletonList(fragment));
            }
        }

        this.fragmentAssignmentStrategyFactory = new FragmentAssignmentStrategyFactory(connectContext, jobSpec, executionDAG);
    }

    public static TQueryGlobals genQueryGlobals(Instant startTime, String timezone) {
        TQueryGlobals queryGlobals = new TQueryGlobals();
        // SET time_zone accepts aliases such as "CST", which ZoneId cannot resolve without the alias map.
        ZoneId zoneId = ZoneId.of(timezone, TimeUtils.TIME_ZONE_ALIAS_MAP);
        String nowString = DATE_FORMAT.format(startTime.atZone(zoneId));
        queryGlobals.setNow_string(nowString);
        queryGlobals.setTimestamp_ms(startTime.toEpochMilli());
        queryGlobals.setTimestamp_us(startTime.getEpochSecond() * 1000000 + startTime.getNano() / 1000);
        if (timezone.equals("CST")) {
            queryGlobals.setTime_zone(TimeUtils.DEFAULT_TIME_ZONE);
        } else {
            queryGlobals.setTime_zone(timezone);
        }
        return queryGlobals;
    }

    private WorkerProvider.Factory newWorkerProviderFactory() {
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        boolean skipBlackList = sessionVariable.isSkipBlackList();

        if (RunMode.isSharedDataMode()) {
            BlacklistBackupRoutingPolicy blacklistBackupRoutingPolicy =
                    sessionVariable.getBlacklistBackupRoutingPolicy();
            if (skipBlackList) {
                return new com.starrocks.lake.qe.scheduler.SkipBlacklistSharedDataWorkerProvider.Factory(
                        blacklistBackupRoutingPolicy);
            } else {
                return new DefaultSharedDataWorkerProvider.Factory(blacklistBackupRoutingPolicy);
            }
        } else {
            if (skipBlackList) {
                return new SkipBlacklistWorkerProvider.Factory();
            } else {
                return new DefaultWorkerProvider.Factory();
            }
        }
    }

    public TUniqueId getQueryId() {
        return jobSpec.getQueryId();
    }

    public ConnectContext getConnectContext() {
        return connectContext;
    }

    public ExecutionDAG getExecutionDAG() {
        return executionDAG;
    }

    public TDescriptorTable getDescriptorTable() {
        return jobSpec.getDescTable();
    }

    public List<ExecutionFragment> getFragmentsInPreorder() {
        return executionDAG.getFragmentsInPreorder();
    }

    public TNetworkAddress getCoordAddress() {
        return coordAddress;
    }

    public TNetworkAddress getBrpcAddress(long workerId) {
        return getWorkerProvider().getWorkerById(workerId).getBrpcAddress();
    }

    public TNetworkAddress getBrpcIpAddress(long workerId) {
        return getWorkerProvider().getWorkerById(workerId).getBrpcIpAddress();
    }

    public TNetworkAddress getAddress(long workerId) {
        ComputeNode worker = getWorkerProvider().getWorkerById(workerId);
        return worker.getAddress();
    }

    /**
     * getWorkerProvider will trigger to load compute resource acquire, use LazyWorkerProvider instead if possible.
     */
    @Deprecated
    public WorkerProvider getWorkerProvider() {
        return lazyWorkerProvider.get();
    }

    public LazyWorkerProvider getLazyWorkerProvider() {
        return lazyWorkerProvider;
    }

    public TWorkGroup getResourceGroup() {
        return jobSpec.getResourceGroup();
    }

    public void prepareExec() throws StarRocksException {
        resetExec();
        computeFragmentInstances();
        traceInstance();
    }

    /**
     * Reset state of all the fragments set in Coordinator, when retrying the same query with the fragments.
     */
    private void resetExec() {
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        lazyWorkerProvider = LazyWorkerProvider.of(() -> workerProviderFactory.captureAvailableWorkers(
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo(),
                sessionVariable.isPreferComputeNode(), sessionVariable.getUseComputeNodes(),
                sessionVariable.getComputationFragmentSchedulingPolicy(), jobSpec.getComputeResource()));

        jobSpec.getFragments().forEach(PlanFragment::reset);
    }

    private void traceInstance() {
        if (LOG.isDebugEnabled()) {
            // TODO(zc): add a switch to close this function
            StringBuilder sb = new StringBuilder();
            int idx = 0;
            sb.append("query id=").append(DebugUtil.printId(jobSpec.getQueryId())).append(",");
            sb.append("fragment=[");
            for (ExecutionFragment execFragment : executionDAG.getFragmentsInPreorder()) {
                if (idx++ != 0) {
                    sb.append(",");
                }
                sb.append(execFragment.getFragmentId());
                execFragment.appendTo(sb);
            }
            sb.append("]");
            LOG.debug(sb.toString());
        }
    }

    @VisibleForTesting
    FragmentScanRangeAssignment getFragmentScanRangeAssignment(PlanFragmentId fragmentId) {
        return executionDAG.getFragment(fragmentId).getScanRangeAssignment();
    }

    @VisibleForTesting
    void computeFragmentInstances() throws StarRocksException {
        startIcebergPlanningAhead();
        for (ExecutionFragment execFragment : executionDAG.getFragmentsInPostorder()) {
            fragmentAssignmentStrategyFactory.create(execFragment, lazyWorkerProvider.get()).assignFragmentToWorker(execFragment);
        }
        if (LOG.isDebugEnabled()) {
            executionDAG.getFragmentsInPreorder().forEach(
                    execFragment -> LOG.debug("fragment {} has instances {}", execFragment.getPlanFragment().getFragmentId(),
                            execFragment.getInstances().size()));
        }

        validateExecutionDAG();

        executionDAG.prepareCaptureVersion(enablePhasedSchedule);
        executionDAG.preparePreExecutedFragments();
        executionDAG.finalizeDAG();
    }

    // The fragments below assign the first scan ranges of their scans one scan after another, and the first pull of
    // an Iceberg scan plans its files. Start that planning for every Iceberg scan first, so the scans plan at the
    // same time; one scan alone gains nothing.
    private void startIcebergPlanningAhead() {
        if (connectContext == null || !connectContext.getSessionVariable().isEnableIcebergParallelScanPlanning()) {
            return;
        }
        List<IcebergScanNode> scans = new ArrayList<>();
        for (ExecutionFragment execFragment : executionDAG.getFragmentsInPostorder()) {
            for (ScanNode scanNode : execFragment.getScanNodes()) {
                if (scanNode instanceof IcebergScanNode icebergScan) {
                    scans.add(icebergScan);
                }
            }
        }
        if (scans.size() > 1) {
            scans.forEach(IcebergScanNode::startPlanningAhead);
        }
    }

    public void assignIncrementalScanRangesToFragmentInstances(ExecutionFragment execFragment) throws
            StarRocksException {
        execFragment.getScanRangeAssignment().clear();
        for (FragmentInstance instance : execFragment.getInstances()) {
            instance.resetAllScanRanges();
        }
        // Reset bucket-aware state too. BucketAwareBackendSelector reads/writes
        // colocatedAssignment.seqToScanRange directly, and its `scanRanges.put(scanId, ...)`
        // only overwrites entries for buckets that appear in the current incremental batch.
        // Buckets that were present in a previous batch but absent from the current one keep
        // their stale scan ranges, so those files get re-emitted to the freshly-reset
        // instance.node2ScanRanges and BE ends up scanning them once per follow-up batch.
        // seqToWorkerId must be preserved: a bucket's worker assignment has to remain stable
        // across batches so the bucket's data keeps landing on the same BE.
        ColocatedBackendSelector.Assignment colocatedAssignment = execFragment.getColocatedAssignment();
        if (colocatedAssignment != null) {
            colocatedAssignment.getSeqToScanRange().clear();
        }
        fragmentAssignmentStrategyFactory.create(execFragment, lazyWorkerProvider.get()).assignFragmentToWorker(execFragment);
    }

    private void validateExecutionDAG() throws StarRocksPlannerException {
        // A multi-instance ResultSink is only legal for Arrow Flight when the client actually opted
        // into multi-endpoint retrieval; otherwise the extra sinks would be silently unread, so keep
        // the guard on for every other case (including an Arrow Flight sink with the flag off).
        boolean arrowFlightMultiEndpoint = connectContext != null
                && connectContext.getSessionVariable().isEnableArrowFlightMultiEndpoint();
        for (ExecutionFragment execFragment : executionDAG.getFragmentsInPreorder()) {
            DataSink sink = execFragment.getPlanFragment().getSink();
            boolean isArrowFlightResultSink = sink instanceof ResultSink
                    && ((ResultSink) sink).getSinkType() == TResultSinkType.ARROW_FLIGHT_PROTOCAL;
            if (sink instanceof ResultSink && execFragment.getInstances().size() > 1
                    && !(isArrowFlightResultSink && arrowFlightMultiEndpoint)) {
                throw new StarRocksPlannerException("This sql plan has multi result sinks", ErrorType.INTERNAL_ERROR);
            }

            if (sink instanceof TableFunctionTableSink && (((TableFunctionTableSink) sink).isWriteSingleFile())
                    && execFragment.getInstances().size() > 1) {
                throw new StarRocksPlannerException(
                        "This sql plan has multi table function table sinks, but set to write single file",
                        ErrorType.INTERNAL_ERROR);
            }
        }
    }

    public TFragmentInstanceFactory createTFragmentInstanceFactory() {
        return new TFragmentInstanceFactory(connectContext, jobSpec, executionDAG, coordAddress);
    }

    public Map<Integer, TNetworkAddress> getChannelIdToBEHTTPMap() {
        if (jobSpec.isStreamLoad()) {
            return executionDAG.getChannelIdToBEHTTP();
        }
        return null;
    }

    public Map<Integer, TNetworkAddress> getChannelIdToBEPortMap() {
        if (jobSpec.isStreamLoad()) {
            return executionDAG.getChannelIdToBEPort();
        }
        return null;
    }

    public static TWorkGroup prepareResourceGroup(ConnectContext connect, ResourceGroupClassifier.QueryType queryType) {
        if (connect == null || !connect.getSessionVariable().isEnableResourceGroup()) {
            return null;
        }

        final ResourceGroupMgr resourceGroupMgr = GlobalStateMgr.getCurrentState().getResourceGroupMgr();
        final SessionVariable sessionVariable = connect.getSessionVariable();
        TWorkGroup resourceGroup = null;

        // 1. try to use the resource group specified by the variable
        if (StringUtils.isNotEmpty(sessionVariable.getResourceGroup())) {
            String rgName = sessionVariable.getResourceGroup();
            resourceGroup = resourceGroupMgr.chooseResourceGroupByName(connect, rgName);
        }

        // 2. try to use the resource group specified by workgroup_id
        long workgroupId = connect.getSessionVariable().getResourceGroupId();
        if (resourceGroup == null && workgroupId > 0) {
            resourceGroup = resourceGroupMgr.chooseResourceGroupByID(connect, workgroupId);
        }

        // 3. if the specified resource group not exist try to use the default one
        if (resourceGroup == null) {
            Set<Long> dbIds = connect.getCurrentSqlDbIds();
            resourceGroup = resourceGroupMgr.chooseResourceGroup(connect, queryType, dbIds);
        }

        if (resourceGroup == null) {
            resourceGroup = resourceGroupMgr.chooseResourceGroupByName(connect, ResourceGroup.DEFAULT_RESOURCE_GROUP_NAME);
        }

        if (resourceGroup != null) {
            connect.getAuditEventBuilder().setResourceGroup(resourceGroup.getName());
            connect.setResourceGroup(resourceGroup);
        } else {
            connect.getAuditEventBuilder().setResourceGroup(ResourceGroup.DEFAULT_RESOURCE_GROUP_NAME);
        }

        return resourceGroup;
    }

}
