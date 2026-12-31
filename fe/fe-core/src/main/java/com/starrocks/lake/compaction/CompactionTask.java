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

import com.google.common.base.Preconditions;
import com.starrocks.proto.AbortCompactionRequest;
import com.starrocks.proto.CompactRequest;
import com.starrocks.proto.CompactResponse;
import com.starrocks.proto.CompactStat;
import com.starrocks.rpc.LakeService;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.transaction.TabletCommitInfo;
import org.apache.commons.collections.CollectionUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.stream.Collectors;

/**
 * CompactionTask is a subtask in {@link CompactionJob}.
 * Each CompactionTask will be executed by a single BE/CN
 * node and may include compaction tasks for multiple tablets.
 */
public class CompactionTask {
    private static final Logger LOG = LogManager.getLogger(CompactionTask.class);
    protected final long nodeId;
    protected final LakeService rpcChannel;
    private final CompactRequest request;
    protected Future<CompactResponse> responseFuture;

    // FOR TEST
    public CompactionTask(long nodeId) {
        this.nodeId = nodeId;
        this.rpcChannel = null;
        this.request = null;
    }

    public CompactionTask(long nodeId, LakeService rpcChannel, CompactRequest request) {
        this.nodeId = nodeId;
        this.rpcChannel = Objects.requireNonNull(rpcChannel, "rpcChannel is null");
        this.request = Objects.requireNonNull(request, "request is null");
        this.responseFuture = null;
    }

    public CompactionTask(long nodeId, LakeService rpcChannel) {
        this.nodeId = nodeId;
        this.rpcChannel = Objects.requireNonNull(rpcChannel, "rpcChannel is null");
        this.request = null;
        this.responseFuture = null;
    }

    enum TaskResult {
      NOT_FINISHED,
      NONE_SUCCESS,
      PARTIAL_SUCCESS,
      ALL_SUCCESS
    }

    public long getNodeId() {
        return nodeId;
    }

    public boolean isDone() {
        return responseFuture != null && responseFuture.isDone();
    }

    public TaskResult getResult() {
        if (!isDone()) {
            return TaskResult.NOT_FINISHED;
        }
        try {
            CompactResponse response = responseFuture.get();
            if (CollectionUtils.isEmpty(response.failedTablets)) {
                // The status is an error when only some tablets failed as well, so it only decides when none is named.
                return isErrorStatus(response) ? TaskResult.NONE_SUCCESS : TaskResult.ALL_SUCCESS;
            } else if (response.failedTablets.size() == request.tabletIds.size()) {
                return TaskResult.NONE_SUCCESS;
            } else {
                return TaskResult.PARTIAL_SUCCESS;
            }
        } catch (ExecutionException e) {
            return TaskResult.NONE_SUCCESS;
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
            return TaskResult.NONE_SUCCESS;
        }
    }

    private static boolean isErrorStatus(CompactResponse response) {
        return response.status != null && TStatusCode.findByValue(response.status.statusCode) != TStatusCode.OK;
    }

    public String getFailMessage() {
        Preconditions.checkState(isDone());
        try {
            CompactResponse response = responseFuture.get();
            if (response.status != null && CollectionUtils.isNotEmpty(response.status.errorMsgs)) {
                return response.status.errorMsgs.get(0);
            } else if (CollectionUtils.isNotEmpty(response.failedTablets)) {
                return String.format("fail to compact tablet %d", response.failedTablets.get(0));
            } else if (isErrorStatus(response)) {
                return String.format("compaction failed with status %s",
                        TStatusCode.findByValue(response.status.statusCode));
            } else {
                return null;
            }
        } catch (Exception e) {
            return e.getMessage();
        }
    }

    public void sendRequest() {
        if (responseFuture == null) {
            responseFuture = rpcChannel.compact(request);
        }
    }

    /**
     * @return true if the abort request was delivered (or the task already finished so there is nothing to
     *         abort), false if the abort RPC failed and should be retried by the caller.
     */
    public boolean abort() {
        TaskResult taskResult = getResult();
        if (taskResult != TaskResult.NOT_FINISHED && taskResult != TaskResult.NONE_SUCCESS) {
            return true;
        }
        AbortCompactionRequest abortRequest = new AbortCompactionRequest();
        abortRequest.txnId = request.txnId;
        try {
            rpcChannel.abortCompaction(abortRequest);
            LOG.info("abort compaction task successfully sent, txn_id: {}, node: {}", request.txnId, nodeId);
            return true;
        } catch (Exception e) {
            LOG.warn("fail to abort compaction task, txn_id: {}, node: {} error: {}", request.txnId,
                    nodeId, e.getMessage());
            return false;
        }
    }

    public List<TabletCommitInfo> buildTabletCommitInfo() {
        return request.tabletIds.stream().map(id -> new TabletCommitInfo(id, nodeId)).collect(Collectors.toList());
    }

    public int tabletCount() {
        return request.tabletIds.size();
    }

<<<<<<< HEAD
=======
    // The tablets of the request that the compute node did not report failed, none when the RPC itself failed. They are
    // counted as getResult() counts them.
    public List<Long> succeededTabletIds() {
        if (!isDone() || getResult() == TaskResult.NONE_SUCCESS) {
            return List.of();
        }
        try {
            CompactResponse response = responseFuture.get();
            Set<Long> failedTabletIds = new HashSet<>();
            if (response.failedTablets != null) {
                failedTabletIds.addAll(response.failedTablets);
            }
            return request.tabletIds.stream().filter(id -> !failedTabletIds.contains(id)).collect(Collectors.toList());
        } catch (ExecutionException e) {
            return List.of();
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
            return List.of();
        }
    }

>>>>>>> 173404b1e4e ([Enhancement][RB-3404] Do not take a compact response with an error status and no failed tablets as successful (#76246))
    public List<CompactStat> getCompactStats() {
        if (!isDone()) {
            return null;
        }
        try {
            CompactResponse response = responseFuture.get();
            return response.compactStats;
        } catch (Exception e) {
            return null;
        }
    }

    public long getSuccessCompactInputFileSize() {
        if (!isDone()) {
            return 0;
        }
        try {
            CompactResponse response = responseFuture.get();
            return response.successCompactionInputFileSize;
        } catch (Exception e) {
            return 0;
        }        
    }
}
