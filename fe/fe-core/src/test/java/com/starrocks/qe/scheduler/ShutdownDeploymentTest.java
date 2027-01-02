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

import com.baidu.jprotobuf.pbrpc.ErrorDataException;
import com.starrocks.metric.MetricRepo;
import com.starrocks.proto.PExecPlanFragmentResult;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SimpleScheduler;
import com.starrocks.qe.scheduler.dag.FragmentInstanceExecState;
import com.starrocks.qe.scheduler.dag.JobSpec;
import com.starrocks.qe.scheduler.slot.DeployState;
import com.starrocks.rpc.BackendServiceClient;
import com.starrocks.rpc.RpcException;
import com.starrocks.system.ComputeNode;
import com.starrocks.thrift.TExecPlanFragmentParams;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TPlanFragmentExecParams;
import com.starrocks.thrift.TQueryOptions;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TUniqueId;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ShutdownDeploymentTest {
    @BeforeAll
    static void initMetrics() {
        MetricRepo.init();
    }

    private static CompletableFuture<PExecPlanFragmentResult> rpcError(String message) {
        return CompletableFuture.failedFuture(new ErrorDataException(
                "A error occurred: errorCode=2001 errorMessage:[127.0.0.1:8060][E2001]" + message, 2001));
    }

    @Test
    void blocklistEveryShuttingDownWorkerBeforeRetry() {
        ConnectContext context = new ConnectContext();
        context.getSessionVariable().setEnablePlanSerializeConcurrently(false);
        JobSpec job = new JobSpec.Builder().queryOptions(new TQueryOptions()).build();
        List<Long> blocked = new ArrayList<>();
        new MockUp<SimpleScheduler>() {
            @Mock
            public void addToBlocklist(Long workerId) {
                blocked.add(workerId);
            }
        };
        List<String> deployments = new ArrayList<>();
        new MockUp<BackendServiceClient>() {
            @Mock
            public Future<PExecPlanFragmentResult> execPlanFragmentAsync(
                    TNetworkAddress address, TExecPlanFragmentParams request, String protocol) {
                deployments.add(address.getHostname());
                return rpcError("cn-3".equals(address.getHostname()) ? "unrelated internal error" : "BE is shutting down");
            }
        };

        DeployState stage = new DeployState();
        List<FragmentInstanceExecState> executions = stage.getThreeStageExecutionsToDeploy().get(0);
        // Two instances on worker 2 must only contribute one failure to the blocklist history.
        for (long id : List.of(1L, 2L, 2L, 3L)) {
            ComputeNode worker = new ComputeNode(id, "cn-" + id, 9050);
            worker.setAlive(true);
            TExecPlanFragmentParams request = new TExecPlanFragmentParams();
            request.setParams(new TPlanFragmentExecParams().setFragment_instance_id(new TUniqueId(0, executions.size())));
            executions.add(FragmentInstanceExecState.createExecution(job, null, 0, request, worker));
        }

        RpcException failure = new RpcException("deployment failed");
        Deployer deployer = new Deployer(context, job, null, null, (status, failed, cause) -> {
            assertTrue(blocked.isEmpty());
            assertEquals(TStatusCode.THRIFT_RPC_ERROR, status.getErrorCode());
            assertEquals(executions.get(0), failed);
            throw failure;
        }, true);
        assertSame(failure, assertThrows(RpcException.class, () -> deployer.deployFragments(stage)));
        assertEquals(List.of("cn-1", "cn-2", "cn-2", "cn-3"), deployments);
        assertEquals(List.of(1L, 2L), blocked.stream().sorted().toList());
    }
}
