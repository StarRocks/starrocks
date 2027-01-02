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

package com.starrocks.qe.scheduler.dag;

import com.baidu.jprotobuf.pbrpc.ErrorDataException;
import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.starrocks.common.Status;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.common.util.RuntimeProfile;
import com.starrocks.metric.MetricRepo;
import com.starrocks.planner.PlanFragmentId;
import com.starrocks.planner.PlanNodeId;
import com.starrocks.planner.ScanNode;
import com.starrocks.proto.PExecPlanFragmentResult;
import com.starrocks.proto.PPlanFragmentCancelReason;
import com.starrocks.proto.PScanRuntimeFilterSummary;
import com.starrocks.proto.StatusPB;
import com.starrocks.qe.QueryStatisticsItem;
import com.starrocks.qe.SimpleScheduler;
import com.starrocks.rpc.AttachmentRequest;
import com.starrocks.rpc.BackendServiceClient;
import com.starrocks.rpc.RpcException;
import com.starrocks.system.ComputeNode;
import com.starrocks.thrift.TExecPlanFragmentParams;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TPlanFragmentDestination;
import com.starrocks.thrift.TReportExecStatusParams;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TUniqueId;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.thrift.TException;
import org.apache.thrift.TSerializer;
import org.jetbrains.annotations.NotNull;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

/**
 * Maintain the single execution of a fragment instance.
 * Executions begin in the state CREATED and transition between states following this diagram:
 *
 * <pre>{@code
 * CREATED ────► DEPLOYING ────► EXECUTING ───► FINISHED
 *                  │                │
 *                  │                │
 *                  │                │
 *                  ├─► CANCELLING ◄─┤
 *                  │       │        │
 *                  │       │        │
 *                  │       ▼        │
 *                  └───► FAILED ◄───┘
 * }
 * </pre>
 * <p>
 * All the methods are thead-safe.
 * The {@link #state} and {@link #profile} are protected by {@code synchronized(this)}.
 */
public class FragmentInstanceExecState {
    private static final Logger LOG = LogManager.getLogger(FragmentInstanceExecState.class);

    private volatile State state = State.CREATED;

    private final JobSpec jobSpec;
    private final PlanFragmentId fragmentId;
    private final TUniqueId instanceId;
    private final int indexInJob;

    /**
     * request and future will be cleaned after deployment completion.
     */
    private TExecPlanFragmentParams requestToDeploy;
    private byte[] serializedRequest;
    private Future<PExecPlanFragmentResult> deployFuture = null;

    private final int fragmentIndex;
    private final RuntimeProfile profile;

    private final ComputeNode worker;
    private final TNetworkAddress address;
    private final long lastMissingHeartbeatTime;
    private final long lastStartTime;

    // Whether the state is FAILED because of the deployment and not because of a report from the worker.
    private boolean deploymentFailed = false;
    // Whether the deployment failed without an answer from the worker: the RPC failed, timed out or was interrupted
    // after the request had been sent. The worker may then run the instance although its state is FAILED.
    private boolean deploymentOutcomeUnknown = false;
    // Whether the worker reported the final status of an instance whose deployment outcome was unknown.
    private boolean doneReportedAfterUnknownDeployment = false;

    private FragmentInstance fragmentInstance;

    /**
     * Create a fake backendExecState, only user for stream load profile.
     */
    public static FragmentInstanceExecState createFakeExecution(TUniqueId fragmentInstanceId,
                                                                TNetworkAddress address) {
        String instanceId = DebugUtil.printId(fragmentInstanceId);
        String name = "Instance " + instanceId + " (host=" + address + ")";
        RuntimeProfile profile = new RuntimeProfile(name);
        profile.addInfoString("Address", String.format("%s:%s", address.hostname, address.port));
        profile.addInfoString("InstanceId", instanceId);

        return new FragmentInstanceExecState(null, null, 0, fragmentInstanceId, 0, null, profile, null, null, -1, -1);
    }

    public static FragmentInstanceExecState createExecution(JobSpec jobSpec,
                                                            PlanFragmentId fragmentId,
                                                            int fragmentIndex,
                                                            TExecPlanFragmentParams request,
                                                            ComputeNode worker) {
        TNetworkAddress address = worker.getAddress();
        String instanceId = DebugUtil.printId(request.params.fragment_instance_id);
        String name = "Instance " + instanceId + " (host=" + address + ")";
        RuntimeProfile profile = new RuntimeProfile(name);
        profile.addInfoString("Address", String.format("%s:%s", address.hostname, address.port));
        profile.addInfoString("InstanceId", instanceId);

        return new FragmentInstanceExecState(jobSpec,
                fragmentId, fragmentIndex,
                request.params.getFragment_instance_id(), request.getBackend_num(),
                request,
                profile,
                worker, address, worker.getLastMissingHeartbeatTime(), worker.getLastStartTime());
    }

    private FragmentInstanceExecState(JobSpec jobSpec,
                                      PlanFragmentId fragmentId,
                                      int fragmentIndex,
                                      TUniqueId instanceId,
                                      int indexInJob,
                                      TExecPlanFragmentParams requestToDeploy,
                                      RuntimeProfile profile,
                                      ComputeNode worker,
                                      TNetworkAddress address,
                                      long lastMissingHeartbeatTime,
                                      long lastStartTime) {
        this.jobSpec = jobSpec;
        // fake fragment instance exec state
        if (jobSpec == null) {
            state = State.EXECUTING;
        }
        this.fragmentId = fragmentId;
        this.fragmentIndex = fragmentIndex;
        this.instanceId = instanceId;
        this.indexInJob = indexInJob;

        this.requestToDeploy = requestToDeploy;

        this.profile = profile;

        this.address = address;
        this.worker = worker;
        this.lastMissingHeartbeatTime = lastMissingHeartbeatTime;
        this.lastStartTime = lastStartTime;
    }

    public void serializeRequest() {
        try {
            TSerializer serializer = AttachmentRequest.getSerializer(jobSpec.getPlanProtocol());
            serializedRequest = serializer.serialize(requestToDeploy);
            requestToDeploy = null;
        } catch (TException ignore) {
            // throw exception means serializedRequest will be empty, and then we will treat it as not serialized
        }
    }

    // Mark this instance EXECUTING for a BE-local pipeline load (classic sync stream load /
    // routine load) whose fragment runs in-process on the receiving BE WITHOUT an FE-driven
    // deploy. Without this the state stays CREATED and the BE exec-state/profile report is
    // rejected as a duplicate, so the load profile is never collected.
    public void markLocalExecuting() {
        transitionState(State.CREATED, State.EXECUTING);
    }

    public void changeStateIntoDeploying() {
        transitionState(State.CREATED, State.DEPLOYING);
    }

    public void setDeployFuture(Future<PExecPlanFragmentResult> deployFuture) {
        this.deployFuture = deployFuture;
    }

    /**
     * Deploy the fragment instance to the worker asynchronously.
     * The state transitions to DEPLOYING.
     */
    public void deployAsync() {
        transitionState(State.CREATED, State.DEPLOYING);

        TNetworkAddress brpcAddress = worker.getBrpcAddress();
        try {
            // when `set enable_plan_serialize_concurrently = false` or encountered exception when serializing.
            if (serializedRequest != null && serializedRequest.length != 0) {
                deployFuture = BackendServiceClient.getInstance().execPlanFragmentAsync(brpcAddress, serializedRequest,
                        jobSpec.getPlanProtocol());
            } else {
                deployFuture = BackendServiceClient.getInstance().execPlanFragmentAsync(brpcAddress, requestToDeploy,
                        jobSpec.getPlanProtocol());
            }
        } catch (RpcException | TException e) {
            // DO NOT throw exception here, return a complete future with error code,
            // so that the following logic will cancel the fragment.
            deployFuture = new Future<PExecPlanFragmentResult>() {
                @Override
                public boolean cancel(boolean mayInterruptIfRunning) {
                    return false;
                }

                @Override
                public boolean isCancelled() {
                    return false;
                }

                @Override
                public boolean isDone() {
                    return true;
                }

                @Override
                public PExecPlanFragmentResult get() {
                    PExecPlanFragmentResult result = new PExecPlanFragmentResult();
                    StatusPB pStatus = new StatusPB();
                    pStatus.errorMsgs = Lists.newArrayList();
                    pStatus.errorMsgs.add(e.getMessage());
                    if (e instanceof RpcException) {
                        // use THRIFT_RPC_ERROR so that this BE will be added to the blacklist later.
                        pStatus.statusCode = TStatusCode.THRIFT_RPC_ERROR.getValue();
                    } else {
                        pStatus.statusCode = TStatusCode.INTERNAL_ERROR.getValue();
                    }
                    result.status = pStatus;
                    return result;
                }

                @Override
                public PExecPlanFragmentResult get(long timeout, @NotNull TimeUnit unit) {
                    return get();
                }
            };
        } finally {
            serializedRequest = null; // clear serializedRequest after deploy
            requestToDeploy = null; // clear requestToDeploy after deploy
        }
    }

    public static class DeploymentResult {
        private final TStatusCode statusCode;
        private final String errMessage;
        private final Throwable failure;

        public DeploymentResult(TStatusCode statusCode, String errMessage, Throwable failure) {
            this.statusCode = statusCode;
            this.errMessage = errMessage;
            this.failure = failure;
        }

        public Status getStatus() {
            return new Status(statusCode, errMessage);
        }

        public TStatusCode getStatusCode() {
            return statusCode;
        }

        public boolean isWorkerShuttingDown() {
            // Both fragment RPCs report shutdown via brpc EINTERNAL. Other internal errors share the code.
            if (!(failure instanceof ExecutionException) || !(failure.getCause() instanceof ErrorDataException error)) {
                return false;
            }
            return error.getErrorCode() == 2001 && error.getMessage() != null &&
                    error.getMessage().endsWith("[E2001]BE is shutting down");
        }

        public Throwable getFailure() {
            return failure;
        }
    }

    /**
     * Wait for the response of deployment.
     * The state transitions to EXECUTING or FAILED, if it is at DEPLOYING state.
     *
     * @param deployTimeoutMs The timeout of deployment.
     * @return The deployment result.
     * - With OK status, if the deployment succeeds.
     * - With non-OK status and failure, otherwise.
     */
    public DeploymentResult waitForDeploymentCompletion(long deployTimeoutMs) {
        Preconditions.checkState(State.CREATED != state, "wait for deployment completion before deploying");

        TStatusCode code;
        String errMsg = null;
        Throwable failure = null;
        List<Integer> closedScanNodes = null;
        List<PScanRuntimeFilterSummary> runtimeFilterSummaries = null;
        try {
            PExecPlanFragmentResult result = deployFuture.get(deployTimeoutMs, TimeUnit.MILLISECONDS);
            closedScanNodes = result.getClosedScanNodes();
            runtimeFilterSummaries = result.getRuntimeFilterSummaries();
            code = TStatusCode.findByValue(result.status.statusCode);
            if (!CollectionUtils.isEmpty(result.status.errorMsgs)) {
                errMsg = result.status.errorMsgs.get(0);
            }

        } catch (ExecutionException e) {
            LOG.warn("catch a execute exception", e);
            code = TStatusCode.THRIFT_RPC_ERROR;
            failure = e;
        } catch (InterruptedException e) { // NOSONAR
            LOG.warn("catch a interrupt exception", e);
            code = TStatusCode.INTERNAL_ERROR;
            failure = e;
        } catch (TimeoutException e) {
            LOG.warn("catch a timeout exception", e);
            code = TStatusCode.TIMEOUT;
            errMsg = "deploy query timeout.";
            failure = e;
        }

        MetricRepo.COUNTER_BRPC_EXEC_PLAN_FRAGMENT.increase(1L);
        if (code == TStatusCode.OK) {
            transitionState(State.DEPLOYING, State.EXECUTING);
        } else {
            MetricRepo.COUNTER_BRPC_EXEC_PLAN_FRAGMENT_ERROR.increase(1L);
            // A failure means no answer from the worker, which may have started the instance anyway. Without a
            // failure, the worker answered with an error, or the request could not be sent.
            failDeployment(failure != null);

            if (errMsg == null) {
                errMsg = "exec rpc error.";
            }
            errMsg += " " + String.format("backend [id=%d] [host=%s]", worker.getId(), address.getHostname());

            LOG.warn("exec plan fragment failed, errmsg={}, code={}, fragmentId={}, backend={}:{}",
                    errMsg, code, getFragmentId(), address.hostname, address.port);
        }

        if (closedScanNodes != null) {
            for (int id : closedScanNodes) {
                ScanNode scanNode = fragmentInstance.getExecFragment().getScanNode(new PlanNodeId(id));
                if (scanNode != null) {
                    scanNode.setReachLimit();
                }
            }
        }
        if (runtimeFilterSummaries != null && code == TStatusCode.OK) {
            for (PScanRuntimeFilterSummary summary : runtimeFilterSummaries) {
                if (summary.nodeId == null) {
                    continue;
                }
                ScanNode scanNode = fragmentInstance.getExecFragment().getScanNode(new PlanNodeId(summary.nodeId));
                if (scanNode != null) {
                    scanNode.addRuntimeFilterSummary(summary);
                }
            }
        }

        requestToDeploy = null;
        deployFuture = null;
        return new DeploymentResult(code, errMsg, failure);
    }

    /**
     * Update the execution state and profile from the report RPC.
     *
     * @param params The report RPC request.
     * @return true if the state is updated. Otherwise, return false.
     */
    public synchronized boolean updateExecStatus(TReportExecStatusParams params) {
        switch (state) {
            case FAILED:
                if (deploymentOutcomeUnknown && params.isDone()) {
                    // the worker had started the instance after all, and has stopped it now
                    doneReportedAfterUnknownDeployment = true;
                }
                return false;
            case CREATED:
            case FINISHED: // duplicate packet
                return false;
            case DEPLOYING:
            case EXECUTING:
            case CANCELLING:
            default:
                if (params.isDone()) {
                    if (params.getStatus() == null || params.getStatus().getStatus_code() == TStatusCode.OK) {
                        transitionState(State.FINISHED);
                    } else {
                        transitionState(State.FAILED);
                    }
                }
                return true;
        }
    }

    public synchronized void updateRunningProfile(TReportExecStatusParams execStatusParams) {
        if (execStatusParams.isSetProfile()) {
            profile.update(execStatusParams.profile);
        }
    }

    /**
     * Cancel the fragment instance with error message.
     *
     * @param cancelReason The cancel reason.
     * @param errorMessage The detailed error message (used for INTERNAL_ERROR).
     * @return true if cancel succeeds. Otherwise, return false.
     */
    public synchronized boolean cancelFragmentInstance(PPlanFragmentCancelReason cancelReason, String errorMessage) {
        if (LOG.isDebugEnabled()) {
            LOG.debug(
                    "cancelRemoteFragments state={}  backend: {}, fragment instance id={}, reason: {}, error: {}",
                    state, worker.getId(), DebugUtil.printId(instanceId), cancelReason.name(), errorMessage);
        }

        switch (state) {
            case CREATED:
            case CANCELLING:
            case FINISHED:
            case FAILED:
                return false;
            case DEPLOYING: // The cancelling request may arrive earlier than the deployed response.
            case EXECUTING:
            default:
                transitionState(State.CANCELLING);
        }

        TNetworkAddress brpcAddress = worker.getBrpcAddress();
        try {
            BackendServiceClient.getInstance().cancelPlanFragmentAsync(brpcAddress,
                    jobSpec.getQueryId(), instanceId, cancelReason,
                    jobSpec.isEnablePipeline(), errorMessage);
        } catch (RpcException e) {
            LOG.warn("cancel plan fragment get a exception, address={}:{}", brpcAddress.getHostname(),
                    brpcAddress.getPort(), e);
            SimpleScheduler.addToBlocklist(worker.getId());
            return false;
        }

        return true;
    }

    /**
     * Ask the worker to stop this instance if its deployment failed without an answer: the worker may have started
     * it, and {@link #cancelFragmentInstance} sends nothing for a FAILED instance.
     */
    public void cancelAfterUnknownDeployment(PPlanFragmentCancelReason cancelReason, String errorMessage) {
        synchronized (this) {
            if (!deploymentOutcomeUnknown || doneReportedAfterUnknownDeployment) {
                return;
            }
        }
        TNetworkAddress brpcAddress = worker.getBrpcAddress();
        try {
            BackendServiceClient.getInstance().cancelPlanFragmentAsync(brpcAddress,
                    jobSpec.getQueryId(), instanceId, cancelReason,
                    jobSpec.isEnablePipeline(), errorMessage);
        } catch (RpcException e) {
            LOG.warn("cancel plan fragment get a exception, address={}:{}", brpcAddress.getHostname(),
                    brpcAddress.getPort(), e);
        }
    }

    /**
     * Whether this instance can no longer run on its worker: it was never deployed, its deployment could not be sent
     * or got an error as the answer, or the worker reported its final status. Neither missed heartbeats nor a new
     * start time of the worker prove that it stopped: a worker may still write behind a network partition, and a
     * worker that restarted right before the deployment may run the instance in its new process.
     */
    public synchronized boolean hasStopped() {
        switch (state) {
            case CREATED:
            case FINISHED:
                return true;
            case FAILED:
                return !deploymentOutcomeUnknown || doneReportedAfterUnknownDeployment;
            default:
                return false;
        }
    }

    public boolean hasBeenDeployed() {
        return state.hasBeenDeployed();
    }

    /**
     * Whether the deployment failed. {@link #updateExecStatus} accepts no report of such an instance.
     */
    public synchronized boolean hasDeploymentFailed() {
        return deploymentFailed;
    }

    public boolean isFinished() {
        return state.isTerminal();
    }

    public PlanFragmentId getFragmentId() {
        return fragmentId;
    }

    public TUniqueId getInstanceId() {
        return instanceId;
    }

    public Integer getIndexInJob() {
        return indexInJob;
    }

    public ComputeNode getWorker() {
        return worker;
    }

    public TNetworkAddress getAddress() {
        return address;
    }

    public int getFragmentIndex() {
        return fragmentIndex;
    }

    public RuntimeProfile getProfile() {
        return profile;
    }

    public synchronized void printProfile(StringBuilder builder) {
        profile.computeTimeInProfile();
        profile.prettyPrint(builder, "");
    }

    public synchronized boolean computeTimeInProfile(int maxFragmentId) {
        if (this.fragmentIndex < 0 || this.fragmentIndex > maxFragmentId) {
            LOG.warn("profileFragmentId {} should be in [0, {})", fragmentIndex, maxFragmentId);
            return false;
        }
        profile.computeTimeInProfile();
        return true;
    }

    public boolean isBackendStateHealthy() {
        // There are two scenarios:
        // 1. heartbeat is ok, but `lastStartTime` updated, it means the backend is really restarted. we use `lastStartTime`
        // to detect backend restart while`heartbeat_retry_times` hasn't been exceeded, in which case only checking
        // `lastMissingHeartbeatTime` is not enough.
        // 2. heartbeat failed after `heartbeat_retry_times` times, the `lastMissingHeartbeatTime` will be updated for
        // that backend, we will treat this case as backend un-responsible and make the query fail fast
        if (worker.getLastStartTime() > lastStartTime || worker.getLastMissingHeartbeatTime() > lastMissingHeartbeatTime) {
            LOG.warn("backend {} is down while joining the coordinator. job id: {}", worker.getId(),
                    jobSpec.getLoadJobId());
            return false;
        }
        return true;
    }

    public QueryStatisticsItem.FragmentInstanceInfo buildFragmentInstanceInfo() {
        return new QueryStatisticsItem.FragmentInstanceInfo.Builder()
                .instanceId(instanceId)
                .fragmentId(String.valueOf(fragmentId))
                .address(address)
                .build();
    }

    public List<TPlanFragmentDestination> getDestinations() {
        if (requestToDeploy == null) {
            return Collections.emptyList();
        }
        if (!requestToDeploy.getParams().getDestinations().isEmpty()) {
            return requestToDeploy.getParams().getDestinations();
        }
        if (requestToDeploy.getFragment().isSetOutput_sink() &&
                requestToDeploy.getFragment().getOutput_sink().isSetMulti_cast_stream_sink()) {
            return requestToDeploy.getFragment().getOutput_sink().getMulti_cast_stream_sink()
                    .getDestinations().stream()
                    .flatMap(Collection::stream)
                    .collect(Collectors.toList());
        }
        return Collections.emptyList();
    }

    private synchronized void transitionState(State to) {
        state = to;
    }

    private synchronized void transitionState(State from, State to) {
        if (state == from) {
            state = to;
        }
    }

    private synchronized void failDeployment(boolean outcomeUnknown) {
        if (state == State.DEPLOYING) {
            state = State.FAILED;
            deploymentFailed = true;
            deploymentOutcomeUnknown = outcomeUnknown;
        }
    }

    public State getState() {
        return state;
    }

    public enum State {
        CREATED,
        DEPLOYING,
        EXECUTING,
        CANCELLING,

        FINISHED,
        FAILED;

        public boolean hasBeenDeployed() {
            return this != CREATED;
        }

        public boolean isTerminal() {
            return this == FINISHED || this == FAILED;
        }

        public boolean isFinished() {
            return this == FINISHED;
        }
    }

    public FragmentInstance getFragmentInstance() {
        return fragmentInstance;
    }

    public void setFragmentInstance(FragmentInstance fragmentInstance) {
        this.fragmentInstance = fragmentInstance;
    }

    public TExecPlanFragmentParams getRequestToDeploy() {
        return requestToDeploy;
    }

    public void setRequestToDeploy(TExecPlanFragmentParams requestToDeploy) {
        this.requestToDeploy = requestToDeploy;
    }
}
