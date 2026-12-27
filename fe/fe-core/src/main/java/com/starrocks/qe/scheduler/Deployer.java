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

package com.starrocks.qe.scheduler;

import com.google.api.client.util.Sets;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.starrocks.common.Config;
import com.starrocks.common.ConfigRefreshDaemon;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.Status;
import com.starrocks.common.ThreadPoolManager;
import com.starrocks.common.profile.Timer;
import com.starrocks.common.profile.Tracers;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.proto.PExecBatchPlanFragmentsResult;
import com.starrocks.proto.PExecPlanFragmentResult;
import com.starrocks.proto.StatusPB;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.ExecuteExceptionHandler;
import com.starrocks.qe.scheduler.dag.ExecutionDAG;
import com.starrocks.qe.scheduler.dag.ExecutionFragment;
import com.starrocks.qe.scheduler.dag.FragmentInstance;
import com.starrocks.qe.scheduler.dag.FragmentInstanceExecState;
import com.starrocks.qe.scheduler.dag.JobSpec;
import com.starrocks.qe.scheduler.slot.DeployState;
import com.starrocks.rpc.AttachmentRequest;
import com.starrocks.rpc.BackendServiceClient;
import com.starrocks.rpc.RpcException;
import com.starrocks.thrift.TDescriptorTable;
import com.starrocks.thrift.TExecBatchPlanFragmentsParams;
import com.starrocks.thrift.TExecPlanFragmentParams;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TPlanFragment;
import com.starrocks.thrift.TQueryOptions;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TUniqueId;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.thrift.TException;
import org.apache.thrift.TSerializer;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static com.starrocks.qe.scheduler.dag.FragmentInstanceExecState.DeploymentResult;

/**
 * The utility class to deploy fragment instances to workers.
 */
public class Deployer {
    private static final Logger LOG = LogManager.getLogger(Deployer.class);
    private static final ThreadPoolExecutor EXECUTOR;

    static {
        int threadPoolSize = resolveMaxThreadPoolSize(Config.deploy_serialization_thread_pool_size);
        int minThreadPoolSize = clampMinThreadPoolSize(Config.deploy_serialization_min_thread_pool_size, threadPoolSize);
        int threadPoolQueueSize = Config.deploy_serialization_queue_size > 0 ? Config.deploy_serialization_queue_size :
                threadPoolSize * 2;
        EXECUTOR = ThreadPoolManager.newDaemonThreadPool(minThreadPoolSize, threadPoolSize, 60, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(threadPoolQueueSize), new ThreadPoolExecutor.AbortPolicy(),
                "deployer", true);
        ThreadPoolManager.registerAllThreadPoolMetric();
    }

    public static void registerConfigListener(ConfigRefreshDaemon daemon) {
        daemon.registerListener(() -> {
            int newMax = resolveMaxThreadPoolSize(Config.deploy_serialization_thread_pool_size);
            int newMin = clampMinThreadPoolSize(Config.deploy_serialization_min_thread_pool_size, newMax);
            resizeExecutor(EXECUTOR, newMin, newMax);
        });
    }

    static int resolveMaxThreadPoolSize(int configured) {
        return Math.max(ThreadPoolManager.cpuCores(), configured);
    }

    static int clampMinThreadPoolSize(int configured, int maxPoolSize) {
        return Math.min(Math.max(1, configured), maxPoolSize);
    }

    static void resizeExecutor(ThreadPoolExecutor executor, int newMin, int newMax) {
        int curMax = executor.getMaximumPoolSize();
        int curMin = executor.getCorePoolSize();
        if (newMax == curMax && newMin == curMin) {
            return;
        }
        // ThreadPoolExecutor enforces core <= max on each setter, so order matters.
        if (newMax >= curMax) {
            executor.setMaximumPoolSize(newMax);
            executor.setCorePoolSize(newMin);
        } else {
            executor.setCorePoolSize(newMin);
            executor.setMaximumPoolSize(newMax);
        }
    }

    private final ConnectContext context;
    private final JobSpec jobSpec;
    private final ExecutionDAG executionDAG;

    private final TFragmentInstanceFactory tFragmentInstanceFactory;
    private final TDescriptorTable emptyDescTable;
    private final long deliveryTimeoutMs;
    private final boolean enablePlanSerializeConcurrently;

    private final FailureHandler failureHandler;
    private final boolean needDeploy;

    private final Set<Long> deployedWorkerIds = Sets.newHashSet();
    private BooleanSupplier cancellationRequested = () -> false;
    private Consumer<List<FragmentInstanceExecState>> postCancelHandler = ignored -> {
    };

    public void setCancellationRequested(BooleanSupplier cancellationRequested) {
        this.cancellationRequested = cancellationRequested;
    }

    public void setPostCancelHandler(Consumer<List<FragmentInstanceExecState>> postCancelHandler) {
        this.postCancelHandler = postCancelHandler != null ? postCancelHandler : ignored -> {
        };
    }

    public void checkCancellation() throws StarRocksException {
        if (cancellationRequested.getAsBoolean()) {
            throw new StarRocksException("Query has been cancelled");
        }
    }

    static void waitForSerialization(Future<?> future, BooleanSupplier cancelled)
            throws InterruptedException, ExecutionException, StarRocksException {
        waitForSerialization(future, cancelled, null);
    }

    // Do not cancel or discard deployment futures: a worker may already be executing the request.
    // This helper is used only for local serialization, before any RPC for this batch is sent.
    static void waitForSerialization(Future<?> future, BooleanSupplier cancelled, String queryId)
            throws InterruptedException, ExecutionException, StarRocksException {
        long startNanos = System.nanoTime();
        boolean slowLogged = false;
        while (true) {
            if (cancelled.getAsBoolean()) {
                throw new StarRocksException("Query has been cancelled");
            }
            try {
                future.get(50, TimeUnit.MILLISECONDS);
                return;
            } catch (TimeoutException ignored) {
                // Recheck cancellation even when serialization is blocked.
                if (!slowLogged && System.nanoTime() - startNanos >= TimeUnit.SECONDS.toNanos(2)) {
                    LOG.warn("Slow serialize request, query: {}", queryId);
                    slowLogged = true;
                }
            }
        }
    }

    public Deployer(ConnectContext context,
                    JobSpec jobSpec,
                    ExecutionDAG executionDAG,
                    TNetworkAddress coordAddress,
                    FailureHandler failureHandler,
                    boolean needDeploy) {
        this.context = context;
        this.jobSpec = jobSpec;
        this.executionDAG = executionDAG;

        this.tFragmentInstanceFactory = new TFragmentInstanceFactory(context, jobSpec, executionDAG, coordAddress);
        this.emptyDescTable = new TDescriptorTable()
                .setIs_cached(true)
                .setTupleDescriptors(Collections.emptyList());

        TQueryOptions queryOptions = jobSpec.getQueryOptions();
        this.deliveryTimeoutMs = Math.min(queryOptions.query_timeout, queryOptions.query_delivery_timeout) * 1000L;

        this.failureHandler = failureHandler;
        this.needDeploy = needDeploy;
        this.enablePlanSerializeConcurrently = context.getSessionVariable().getEnablePlanSerializeConcurrently();
    }

    public DeployState createFragmentExecStates(List<ExecutionFragment> concurrentFragments) {
        final DeployState deployState = new DeployState();
        concurrentFragments.forEach(fragment ->
                this.createFragmentInstanceExecStates(fragment, deployState.getThreeStageExecutionsToDeploy()));
        return deployState;
    }

    public void deployFragments(DeployState deployState)
            throws RpcException, StarRocksException {

        if (!needDeploy) {
            return;
        }
        checkCancellation();

        final List<List<FragmentInstanceExecState>> threeStageExecutionsToDeploy =
                deployState.getThreeStageExecutionsToDeploy();

        if (enablePlanSerializeConcurrently) {
            List<Future<?>> futures = new ArrayList<>();
            boolean completedNormally = false;
            try (Timer ignored = Tracers.watchScope(Tracers.Module.SCHEDULER, "DeploySerializeConcurrencyTime")) {
                for (List<FragmentInstanceExecState> execStates : threeStageExecutionsToDeploy) {
                    for (FragmentInstanceExecState execState : execStates) {
                        checkCancellation();
                        try {
                            Future<?> f = EXECUTOR.submit(execState::serializeRequest);
                            futures.add(f);
                        } catch (RejectedExecutionException e) {
                            // If the thread pool is full, we will serialize the request in the current thread.
                        }
                    }
                }
                String queryId = DebugUtil.printId(context.getQueryId());
                for (Future<?> future : futures) {
                    waitForSerialization(future, cancellationRequested, queryId);
                }
                completedNormally = true;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new StarRocksException("Interrupted while serializing query", e);
            } catch (ExecutionException e) {
                LOG.warn("Error serialize request during deployFragments", e);
                throw new StarRocksException(e);
            } finally {
                if (!completedNormally) {
                    // Queued tasks need not run. Running serialization is not interrupted; it owns its
                    // request until it returns, and no request from this cancelled/failed batch will be sent.
                    futures.forEach(future -> future.cancel(false));
                }
            }
        }

        for (List<FragmentInstanceExecState> executions : threeStageExecutionsToDeploy) {
            checkCancellation();
            List<FragmentInstanceExecState> submitted = new ArrayList<>();
            try (Timer ignored = Tracers.watchScope(Tracers.Module.SCHEDULER, "DeployStageByStageTime")) {
                // Preserve the existing wait and timeout policy for the submitted prefix.
                // A timeout still leaves the remote outcome unknown.
                for (FragmentInstanceExecState execution : executions) {
                    if (cancellationRequested.getAsBoolean()) {
                        break;
                    }
                    execution.deployAsync();
                    submitted.add(execution);
                }
            }
            try (Timer ignored = Tracers.watchScope(Tracers.Module.SCHEDULER, "DeployWaitTime")) {
                waitForDeploymentCompletion(submitted);
            } finally {
                if (cancellationRequested.getAsBoolean() && !submitted.isEmpty()) {
                    postCancelHandler.accept(submitted);
                }
            }
            checkCancellation();
        }
    }

    public interface FailureHandler {
        void apply(Status status, FragmentInstanceExecState execution, Throwable failure) throws RpcException,
                StarRocksException;
    }

    private void createFragmentInstanceExecStates(ExecutionFragment fragment,
                                                  List<List<FragmentInstanceExecState>> threeStageExecutionsToDeploy) {
        Preconditions.checkState(!fragment.getInstances().isEmpty());

        // This is a load process, and it is the first fragment.
        // we should add all BackendExecState of this fragment to needCheckBackendExecStates,
        // so that we can check these backends' state when joining this Coordinator
        boolean needCheckExecutionState = jobSpec.isLoadType() && fragment.getFragmentIndex() == 0;
        boolean isEnablePipeline = jobSpec.isEnablePipeline();
        // if pipeline is enable and current fragment contain olap table sink, in fe we will
        // calculate the number of all tablet sinks in advance and assign them to each fragment instance
        boolean enablePipelineTableSinkDop = isEnablePipeline && fragment.getPlanFragment().hasTableSink();

        List<List<FragmentInstance>> threeStageInstancesToDeploy = ImmutableList.of(
                new ArrayList<>(), new ArrayList<>(), new ArrayList<>());

        // Fragment Instance carrying runtime filter params for runtime filter coordinator
        // must be delivered at first.
        Map<Boolean, List<FragmentInstance>> instanceSplits =
                fragment.getInstances().stream().collect(
                        Collectors.partitioningBy(instance -> {
                            if (deployedWorkerIds.contains(instance.getWorkerId())) {
                                return false;
                            }
                            if (instance.getExecFragment().isRuntimeFilterCoordinator()) {
                                deployedWorkerIds.add(instance.getWorkerId());
                                return true;
                            }
                            return false;
                        }));
        // stage 0 holds the instance carrying runtime filter params that used to initialize
        // global runtime filter coordinator if exists.
        
        threeStageInstancesToDeploy.get(0).addAll(instanceSplits.get(true));

        List<FragmentInstance> restInstances = instanceSplits.get(false);
        if (!isEnablePipeline) {
            threeStageInstancesToDeploy.get(1).addAll(restInstances);
        } else {
            threeStageInstancesToDeploy.get(0).forEach(instance -> deployedWorkerIds.add(instance.getWorkerId()));
            restInstances.forEach(instance -> {
                if (deployedWorkerIds.contains(instance.getWorkerId())) {
                    threeStageInstancesToDeploy.get(2).add(instance);
                } else {
                    deployedWorkerIds.add(instance.getWorkerId());
                    threeStageInstancesToDeploy.get(1).add(instance);
                }
            });
        }

        int totalTableSinkDop = 0;
        if (enablePipelineTableSinkDop) {
            totalTableSinkDop = threeStageInstancesToDeploy.stream()
                    .flatMap(Collection::stream)
                    .mapToInt(FragmentInstance::getTableSinkDop)
                    .sum();
        }
        Preconditions.checkState(totalTableSinkDop >= 0,
                "tableSinkTotalDop = %d should be >= 0", totalTableSinkDop);

        // All the instances share one thrift fragment, which is serialized only once for all their requests. Fall back
        // to a thrift fragment per instance if sharing would lose a per-instance difference.
        TPlanFragment sharedFragment = tFragmentInstanceFactory.createSharedFragment(fragment);
        List<List<TExecPlanFragmentParams>> threeStageRequests =
                createRequests(threeStageInstancesToDeploy, sharedFragment, enablePipelineTableSinkDop, totalTableSinkDop);
        if (sharedFragment != null && !isSharedFragmentConsistent(fragment, sharedFragment, jobSpec.getQueryId())) {
            threeStageRequests =
                    createRequests(threeStageInstancesToDeploy, null, enablePipelineTableSinkDop, totalTableSinkDop);
        }

        for (int stageIndex = 0; stageIndex < threeStageInstancesToDeploy.size(); stageIndex++) {
            List<FragmentInstance> stageInstances = threeStageInstancesToDeploy.get(stageIndex);
            for (int i = 0; i < stageInstances.size(); i++) {
                FragmentInstance instance = stageInstances.get(i);
                FragmentInstanceExecState execution = FragmentInstanceExecState.createExecution(
                        jobSpec,
                        instance.getFragmentId(),
                        fragment.getFragmentIndex(),
                        threeStageRequests.get(stageIndex).get(i),
                        instance.getWorker());
                execution.setFragmentInstance(instance);

                threeStageExecutionsToDeploy.get(stageIndex).add(execution);

                executionDAG.addExecution(execution);

                if (needCheckExecutionState) {
                    executionDAG.addNeedCheckExecution(execution);
                    if (LOG.isDebugEnabled()) {
                        LOG.debug("add need check backend {} for fragment, {} job: {}",
                                execution.getWorker().getId(),
                                fragment.getFragmentId().asInt(), jobSpec.getLoadJobId());
                    }
                }
            }
        }
    }

    private List<List<TExecPlanFragmentParams>> createRequests(List<List<FragmentInstance>> threeStageInstances,
                                                               TPlanFragment sharedFragment,
                                                               boolean enablePipelineTableSinkDop,
                                                               int totalTableSinkDop) {
        List<List<TExecPlanFragmentParams>> threeStageRequests = new ArrayList<>(threeStageInstances.size());
        int accTabletSinkDop = 0;
        for (int stageIndex = 0; stageIndex < threeStageInstances.size(); stageIndex++) {
            List<FragmentInstance> stageInstances = threeStageInstances.get(stageIndex);
            List<TExecPlanFragmentParams> stageRequests = new ArrayList<>(stageInstances.size());
            threeStageRequests.add(stageRequests);

            TDescriptorTable curDescTable;
            if (stageIndex < 2) {
                curDescTable = jobSpec.getDescTable();
            } else {
                curDescTable = emptyDescTable;
            }

            for (FragmentInstance instance : stageInstances) {
                stageRequests.add(tFragmentInstanceFactory.create(instance, sharedFragment, curDescTable,
                        accTabletSinkDop, totalTableSinkDop));
                if (enablePipelineTableSinkDop) {
                    accTabletSinkDop += instance.getTableSinkDop();
                }
            }
        }
        return threeStageRequests;
    }

    /**
     * Check the shared thrift fragment against the one built the regular way after all the requests of the fragment
     * are created, which is what the last instance would have got without sharing. Any per-instance change that
     * sharing loses shows up here, from modifying either a request's fragment or the plan fragment, including the ones
     * {@link com.starrocks.planner.PlanFragment#hasInstanceSpecificSink} does not know about.
     *
     * <p>Sharing is only an optimization, so a difference never fails the query: the caller falls back to a thrift
     * fragment per instance, as before sharing. A difference that only comes from a non-deterministic thrift
     * conversion (equivalent fragments) also falls back, which costs the optimization but not correctness.
     */
    static boolean isSharedFragmentConsistent(ExecutionFragment fragment, TPlanFragment sharedFragment,
                                              TUniqueId queryId) {
        if (sharedFragment.equals(fragment.getPlanFragment().toThrift())) {
            return true;
        }
        LOG.warn("Thrift fragment of fragment {} differs between its instances, fall back to a thrift fragment per " +
                "instance, query: {}", fragment.getFragmentId(), DebugUtil.printId(queryId));
        return false;
    }

    private void waitForDeploymentCompletion(List<FragmentInstanceExecState> executions) throws RpcException,
            StarRocksException {
        if (executions.isEmpty()) {
            return;
        }
        DeploymentResult firstErrResult = null;
        FragmentInstanceExecState firstErrExecution = null;
        for (FragmentInstanceExecState execution : executions) {
            DeploymentResult res = execution.waitForDeploymentCompletion(deliveryTimeoutMs);
            if (TStatusCode.OK == res.getStatusCode()) {
                continue;
            }

            // Handle error results and cancel fragment instances, excluding TIMEOUT errors,
            // until all the delivered fragment instances are completed.
            // Otherwise, the cancellation RPC may arrive at BE before the delivery fragment instance RPC,
            // causing the instances to become stale and only able to be released after a timeout.
            if (firstErrResult == null) {
                firstErrResult = res;
                firstErrExecution = execution;
            } else if (firstErrResult.getStatusCode() == TStatusCode.CANCELLED &&
                    ExecuteExceptionHandler.isRetryableStatus(res.getStatusCode())) {
                // If the first error is cancelled and the subsequent error is retryable, we store the latter to give a chance
                // to retry this query.
                firstErrResult = res;
                firstErrExecution = execution;
            }
            if (TStatusCode.TIMEOUT == res.getStatusCode()) {
                break;
            }
        }

        if (firstErrResult != null) {
            failureHandler.apply(firstErrResult.getStatus(), firstErrExecution, firstErrResult.getFailure());
        }
    }

    public TExecPlanFragmentParams createIncrementalScanRangesRequest(FragmentInstance instance) {
        return tFragmentInstanceFactory.createIncrementalScanRanges(instance);
    }

    public void deployFragmentsForSingleNode(List<FragmentInstanceExecState> fragmentInstanceExecStates)
            throws RpcException, StarRocksException {
        if (!needDeploy) {
            return;
        }
        checkCancellation();

        // 1. change state to DEPLOYING before sending rpc to avoid race condition with report status
        fragmentInstanceExecStates.forEach(FragmentInstanceExecState::changeStateIntoDeploying);

        // 2. send RPC
        Future<PExecBatchPlanFragmentsResult> batchFuture = null;
        try (Timer ignored = Tracers.watchScope(Tracers.Module.SCHEDULER, "DeployStageByStageTime")) {
            batchFuture = execRemoteBatchFragmentsAsync(fragmentInstanceExecStates);
        } catch (Exception e) {
            LOG.warn("deployFragmentsForSingleNode failed", e);
            throw new StarRocksException(e);
        }

        // every fragment instance share the same future
        // if any problem occurs, the first call on this future will throw exception
        FakeDeployFuture sharedFakeFuture = new FakeDeployFuture(batchFuture);
        fragmentInstanceExecStates.forEach(
                fragmentInstanceExecState -> {
                    fragmentInstanceExecState.setDeployFuture(sharedFakeFuture);
                });

        // 3. wait
        try (Timer ignored = Tracers.watchScope(Tracers.Module.SCHEDULER, "DeployWaitTime")) {
            waitForDeploymentCompletion(fragmentInstanceExecStates);
        } finally {
            if (cancellationRequested.getAsBoolean() && !fragmentInstanceExecStates.isEmpty()) {
                postCancelHandler.accept(fragmentInstanceExecStates);
            }
        }
        checkCancellation();
    }

    private static class FakeDeployFuture implements Future<PExecPlanFragmentResult> {
        private final Future<PExecBatchPlanFragmentsResult> batchFuture;
        private PExecPlanFragmentResult cachedResult = null;

        public FakeDeployFuture(Future<PExecBatchPlanFragmentsResult> batchFuture) {
            this.batchFuture = batchFuture;
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            return batchFuture.cancel(mayInterruptIfRunning);
        }

        @Override
        public boolean isCancelled() {
            return batchFuture.isCancelled();
        }

        @Override
        public boolean isDone() {
            return batchFuture.isDone();
        }

        @Override
        public PExecPlanFragmentResult get() throws InterruptedException, ExecutionException {
            if (cachedResult != null) {
                return cachedResult;
            }

            PExecBatchPlanFragmentsResult batchResult = batchFuture.get();

            PExecPlanFragmentResult singleResult = new PExecPlanFragmentResult();
            singleResult.status = batchResult.status;

            cachedResult = singleResult;

            return cachedResult;
        }

        @Override
        public PExecPlanFragmentResult get(long timeout, TimeUnit unit)
                throws InterruptedException, ExecutionException, TimeoutException {
            if (cachedResult != null) {
                return cachedResult;
            }

            PExecBatchPlanFragmentsResult batchResult = batchFuture.get(timeout, unit);

            PExecPlanFragmentResult singleResult = new PExecPlanFragmentResult();
            singleResult.status = batchResult.status;

            cachedResult = singleResult;

            return cachedResult;
        }
    }

    private Future<PExecBatchPlanFragmentsResult> execRemoteBatchFragmentsAsync(
            List<FragmentInstanceExecState> fragmentInstanceExecStateList) throws TException {

        // 0.collect every instance's params as unique param per instance
        List<TExecPlanFragmentParams> requestsToDeploy = new ArrayList<>();
        fragmentInstanceExecStateList.forEach(
                fragmentInstanceExecState -> requestsToDeploy.add(fragmentInstanceExecState.getRequestToDeploy()));

        TNetworkAddress brpcAddress = fragmentInstanceExecStateList.get(0).getWorker().getBrpcAddress();
        TExecBatchPlanFragmentsParams tRequest = new TExecBatchPlanFragmentsParams();
        tRequest.setUnique_param_per_instance(requestsToDeploy);

        // 1. create a common param with desc table, it will prepare first to create query context and desc table
        TExecPlanFragmentParams commonParam = requestsToDeploy.get(0).deepCopy();
        commonParam.setDesc_tbl(jobSpec.getDescTable());
        // the query-level exec stats ids travel with the desc table, which the first request may not carry
        requestsToDeploy.stream()
                .filter(TExecPlanFragmentParams::isSetExec_stats_node_ids)
                .findFirst()
                .ifPresent(request -> commonParam.setExec_stats_node_ids(request.getExec_stats_node_ids()));
        tRequest.setCommon_param(commonParam);

        // 2. clear unique param's desc table and exec stats ids, so fragment instances can prepare parallelly
        tRequest.getUnique_param_per_instance().forEach(instance -> {
            instance.setDesc_tbl(emptyDescTable);
            instance.unsetExec_stats_node_ids();
        });

        try {
            // Todo: consider parallel serialize if this become bottleneck
            TSerializer serializer = AttachmentRequest.getSerializer(jobSpec.getPlanProtocol());
            byte[] serializedRequest = serializer.serialize(tRequest);

            return BackendServiceClient.getInstance()
                    .execBatchPlanFragmentsAsync(brpcAddress, serializedRequest, jobSpec.getPlanProtocol());
        } catch (RpcException | TException e) {
            LOG.warn("execBatchPlanFragmentsAsync failed", e);
            // DO NOT throw exception here, return a complete future with error code,
            // so that the following logic will cancel the fragment.
            return new Future<PExecBatchPlanFragmentsResult>() {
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
                public PExecBatchPlanFragmentsResult get() {
                    PExecBatchPlanFragmentsResult result = new PExecBatchPlanFragmentsResult();
                    StatusPB pStatus = new StatusPB();
                    pStatus.errorMsgs = new ArrayList<>();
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
                public PExecBatchPlanFragmentsResult get(long timeout, TimeUnit unit) {
                    return get();
                }
            };
        }
    }
}

