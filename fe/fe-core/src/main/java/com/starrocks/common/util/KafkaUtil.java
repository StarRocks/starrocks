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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/common/util/KafkaUtil.java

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

package com.starrocks.common.util;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.common.Config;
import com.starrocks.common.ErrorReportException;
import com.starrocks.common.LoadException;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.concurrent.lock.BlockingCallValidator;
import com.starrocks.proto.PKafkaCommitOffsetProxyRequest;
import com.starrocks.proto.PKafkaLoadInfo;
import com.starrocks.proto.PKafkaMetaProxyRequest;
import com.starrocks.proto.PKafkaOffsetBatchProxyRequest;
import com.starrocks.proto.PKafkaOffsetProxyRequest;
import com.starrocks.proto.PKafkaOffsetProxyResult;
import com.starrocks.proto.PProxyRequest;
import com.starrocks.proto.PProxyResult;
import com.starrocks.proto.PStringPair;
import com.starrocks.rpc.BackendServiceClient;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.system.ComputeNode;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.warehouse.cngroup.ComputeResource;
import com.starrocks.warehouse.cngroup.ComputeResourceProvider;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

public class KafkaUtil {
    private static final Logger LOG = LogManager.getLogger(KafkaUtil.class);

    private static final ProxyAPI PROXY_API = new ProxyAPI();

    public static List<Integer> getAllKafkaPartitions(String brokerList, String topic,
                                                      ImmutableMap<String, String> properties,
                                                      ComputeResource computeResource) throws StarRocksException {
        return PROXY_API.getAllKafkaPartitions(brokerList, topic, properties, computeResource);
    }

    // latest offset is (the latest existing message offset + 1)
    public static Map<Integer, Long> getLatestOffsets(String brokerList, String topic,
                                                      ImmutableMap<String, String> properties,
                                                      List<Integer> partitions,
                                                      ComputeResource computeResource) throws StarRocksException {
        return PROXY_API.getLatestOffsets(brokerList, topic, properties, partitions, computeResource);
    }

    public static Map<Integer, Long> getBeginningOffsets(String brokerList, String topic,
                                                         ImmutableMap<String, String> properties,
                                                         List<Integer> partitions,
                                                         ComputeResource computeResource) throws StarRocksException {
        return PROXY_API.getBeginningOffsets(brokerList, topic, properties, partitions, computeResource);
    }

    public static List<PKafkaOffsetProxyResult> getBatchOffsets(List<PKafkaOffsetProxyRequest> requests)
            throws StarRocksException {
        return PROXY_API.getBatchOffsets(requests);
    }

    /**
     * Commits consumer group offsets through the node {@code nodeId}, whose consumer pool most likely holds a
     * consumer of the job; another alive node does it when that one is not alive. Only a node whose heartbeat says it
     * consumes Kafka scan ranges does it: a node of an older version does not know the request and answers OK without
     * committing. {@code offsets} maps a partition to its last consumed offset.
     */
    public static void commitOffsets(String brokerList, String topic, ImmutableMap<String, String> properties,
                                     Map<Integer, Long> offsets, long nodeId, ComputeResource computeResource)
            throws StarRocksException {
        PROXY_API.commitOffsets(brokerList, topic, properties, offsets, nodeId, computeResource);
    }

    public static PKafkaLoadInfo genPKafkaLoadInfo(String brokerList, String topic,
                                                   ImmutableMap<String, String> properties,
                                                   ComputeResource computeResource) {
        PKafkaLoadInfo kafkaLoadInfo = new PKafkaLoadInfo();
        kafkaLoadInfo.brokers = brokerList;
        kafkaLoadInfo.topic = topic;
        if (RunMode.isSharedDataMode()) {
            kafkaLoadInfo.warehouseId = computeResource.getWarehouseId();
            kafkaLoadInfo.workgroupId = computeResource.getWorkerGroupId();
        }
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            PStringPair pair = new PStringPair();
            pair.key = entry.getKey();
            pair.val = entry.getValue();
            if (kafkaLoadInfo.properties == null) {
                kafkaLoadInfo.properties = Lists.newArrayList();
            }
            kafkaLoadInfo.properties.add(pair);
        }
        return kafkaLoadInfo;
    }

    static class ProxyAPI {
        public List<Integer> getAllKafkaPartitions(String brokerList, String topic,
                                                   ImmutableMap<String, String> convertedCustomProperties,
                                                   ComputeResource computeResource)
                throws StarRocksException {
            // create request
            PKafkaMetaProxyRequest metaRequest = new PKafkaMetaProxyRequest();
            metaRequest.kafkaInfo = genPKafkaLoadInfo(brokerList, topic, convertedCustomProperties, computeResource);
            PProxyRequest request = new PProxyRequest();
            request.kafkaMetaRequest = metaRequest;

            PProxyResult result = sendProxyRequest(request);
            return result.kafkaMetaResult.partitionIds;
        }

        public Map<Integer, Long> getLatestOffsets(String brokerList, String topic,
                                                   ImmutableMap<String, String> properties,
                                                   List<Integer> partitions,
                                                   ComputeResource computeResource) throws StarRocksException {
            return getOffsets(brokerList, topic, properties, partitions, true, computeResource);
        }

        public Map<Integer, Long> getBeginningOffsets(String brokerList, String topic,
                                                      ImmutableMap<String, String> properties,
                                                      List<Integer> partitions,
                                                      ComputeResource computeResource) throws StarRocksException {
            return getOffsets(brokerList, topic, properties, partitions, false, computeResource);
        }

        public Map<Integer, Long> getOffsets(String brokerList, String topic,
                                             ImmutableMap<String, String> properties,
                                             List<Integer> partitions, boolean isLatest,
                                             ComputeResource computeResource) throws StarRocksException {
            // create request
            PKafkaOffsetProxyRequest offsetRequest = new PKafkaOffsetProxyRequest();
            offsetRequest.kafkaInfo = genPKafkaLoadInfo(brokerList, topic, properties, computeResource);
            offsetRequest.partitionIds = partitions;
            PProxyRequest request = new PProxyRequest();
            request.kafkaOffsetRequest = offsetRequest;

            // send request
            PProxyResult result = sendProxyRequest(request);

            // assembly result
            Map<Integer, Long> partitionOffsets = Maps.newHashMapWithExpectedSize(partitions.size());
            List<Long> offsets;
            if (isLatest) {
                offsets = result.kafkaOffsetResult.latestOffsets;
            } else {
                offsets = result.kafkaOffsetResult.beginningOffsets;
            }
            for (int i = 0; i < result.kafkaOffsetResult.partitionIds.size(); i++) {
                partitionOffsets.put(result.kafkaOffsetResult.partitionIds.get(i), offsets.get(i));
            }
            return partitionOffsets;
        }

        public List<PKafkaOffsetProxyResult> getBatchOffsets(List<PKafkaOffsetProxyRequest> requests)
                throws StarRocksException {
            // create request
            PProxyRequest pProxyRequest = new PProxyRequest();
            PKafkaOffsetBatchProxyRequest pKafkaOffsetBatchProxyRequest = new PKafkaOffsetBatchProxyRequest();
            pKafkaOffsetBatchProxyRequest.requests = requests;
            pProxyRequest.kafkaOffsetBatchRequest = pKafkaOffsetBatchProxyRequest;

            // send request
            PProxyResult result = sendProxyRequest(pProxyRequest);

            return result.kafkaOffsetBatchResult.results;
        }

        public void commitOffsets(String brokerList, String topic, ImmutableMap<String, String> properties,
                                  Map<Integer, Long> offsets, long nodeId, ComputeResource computeResource)
                throws StarRocksException {
            PKafkaCommitOffsetProxyRequest commitRequest = new PKafkaCommitOffsetProxyRequest();
            commitRequest.kafkaInfo = genPKafkaLoadInfo(brokerList, topic, properties, computeResource);
            commitRequest.partitionIds = new ArrayList<>(offsets.keySet());
            commitRequest.offsets = new ArrayList<>();
            for (int partitionId : commitRequest.partitionIds) {
                commitRequest.offsets.add(offsets.get(partitionId));
            }
            PProxyRequest request = new PProxyRequest();
            request.kafkaCommitOffsetRequest = commitRequest;

            ComputeNode node = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo()
                    .getBackendOrComputeNode(nodeId);
            if (!canCommitOffsets(node)) {
                sendProxyRequest(request, ProxyAPI::canCommitOffsets);
                return;
            }
            BlockingCallValidator.validateNotUnderLock("kafka");
            TNetworkAddress address = new TNetworkAddress(node.getHost(), node.getBrpcPort());
            long kafkaTimeoutSecond = Config.routine_load_kafka_timeout_second;
            try {
                request.timeout = kafkaTimeoutSecond;
                PProxyResult result = BackendServiceClient.getInstance().getInfo(address, request)
                        .get(kafkaTimeoutSecond, TimeUnit.SECONDS);
                TStatusCode code = TStatusCode.findByValue(result.status.statusCode);
                if (code != TStatusCode.OK) {
                    throw new LoadException(String.format("Failed to commit kafka offsets in BE %s, err: %s",
                            address, StringUtils.join(result.status.errorMsgs, ",")));
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new LoadException("Got interrupted when committing kafka offsets in BE " + address);
            } catch (LoadException e) {
                throw e;
            } catch (Exception e) {
                throw new LoadException(String.format("Failed to commit kafka offsets in BE %s, err: %s",
                        address, e.getMessage()));
            }
        }

        // whether the node commits consumer group offsets: alive, and of a version that consumes Kafka scan ranges,
        // which came with the commit request
        private static boolean canCommitOffsets(ComputeNode node) {
            return node != null && node.isAlive() && node.isKafkaScanRangeSupported();
        }

        private PProxyResult sendProxyRequest(PProxyRequest request) throws StarRocksException {
            return sendProxyRequest(request, null);
        }

        // {@code nodeFilter}, when set, tells which of the alive nodes may take the request. It is checked on a node right
        // before the request goes to it, since a heartbeat may change the node while the request is retried.
        private PProxyResult sendProxyRequest(PProxyRequest request, Predicate<ComputeNode> nodeFilter)
                throws StarRocksException {
            // Every public method of this proxy funnels here, and here the thread waits on the
            // BE's answer, which the BE gets from Kafka. Routine-load DDL analysis reaches this.
            BlockingCallValidator.validateNotUnderLock("kafka");
            // TODO: need to refactor after be split into cn + dn
            List<Long> nodeIds = new ArrayList<>();
            if (RunMode.isSharedDataMode()) {
                final WarehouseManager warehouseManager = GlobalStateMgr.getCurrentState().getWarehouseMgr();
                final ComputeResourceProvider computeResourceProvider =
                        warehouseManager.getComputeResourceProvider();
                ComputeResource computeResource = WarehouseManager.DEFAULT_RESOURCE;
                if (request.kafkaMetaRequest != null) {
                    computeResource = computeResourceProvider.ofComputeResource(
                            request.kafkaMetaRequest.kafkaInfo.warehouseId,
                            request.kafkaMetaRequest.kafkaInfo.workgroupId);
                } else if (request.kafkaOffsetRequest != null) {
                    computeResource = computeResourceProvider.ofComputeResource(
                            request.kafkaOffsetRequest.kafkaInfo.warehouseId,
                            request.kafkaOffsetRequest.kafkaInfo.workgroupId);
                } else if (request.kafkaCommitOffsetRequest != null) {
                    computeResource = computeResourceProvider.ofComputeResource(
                            request.kafkaCommitOffsetRequest.kafkaInfo.warehouseId,
                            request.kafkaCommitOffsetRequest.kafkaInfo.workgroupId);
                } else if (request.kafkaOffsetBatchRequest != null && request.kafkaOffsetBatchRequest.requests != null) {
                    // contain kafkaOffsetBatchRequest
                    PKafkaOffsetProxyRequest req = request.kafkaOffsetBatchRequest.requests.get(0);
                    computeResource = computeResourceProvider.ofComputeResource(
                            req.kafkaInfo.warehouseId, req.kafkaInfo.workgroupId);
                }
                List<Long> computeNodeIds = null;
                try {
                    computeNodeIds = warehouseManager.getAllComputeNodeIds(computeResource);
                } catch (ErrorReportException e) {
                    throw new LoadException(
                            String.format("Failed to send get kafka partition info request. err: %s", e.getMessage()));
                }
                for (long nodeId : computeNodeIds) {
                    ComputeNode node = GlobalStateMgr.getCurrentState().getNodeMgr()
                            .getClusterInfo().getBackendOrComputeNode(nodeId);
                    if (node != null && node.isAvailable()) {
                        nodeIds.add(nodeId);
                    }
                }
                if (nodeIds.isEmpty()) {
                    throw new LoadException(
                            "Failed to send get kafka partition info request. err: No alive backends or compute nodes");
                }
            } else {
                nodeIds = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackendIds(true);
                if (nodeIds.isEmpty()) {
                    throw new LoadException("Failed to send get kafka partition info request. err: No alive backends");
                }
            }

            // get info
            long kafkaTimeoutSecond = Config.routine_load_kafka_timeout_second;
            long taskTimeoutSecond = Config.routine_load_task_timeout_second;
            int retryTimes = 0;
            String msg = null;
            long nodeId = -1L;

            while (true) {
                // Remove the last failed or left out node and retry
                nodeIds.remove(nodeId);
                if (nodeIds.isEmpty()) {
                    throw new LoadException(msg);
                }

                Collections.shuffle(nodeIds);
                nodeId = nodeIds.get(0);
                ComputeNode be = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackendOrComputeNode(nodeId);
                // a node the filter leaves out gets no request, which does not count as a retry
                if (nodeFilter != null && !nodeFilter.test(be)) {
                    if (msg == null) {
                        msg = "Failed to send the kafka request. err: No alive backend or compute node supports it";
                    }
                    continue;
                }
                TNetworkAddress address = new TNetworkAddress(be.getHost(), be.getBrpcPort());

                try {
                    request.timeout = kafkaTimeoutSecond;
                    Future<PProxyResult> future = BackendServiceClient.getInstance().getInfo(address, request);
                    PProxyResult result = future.get(kafkaTimeoutSecond, TimeUnit.SECONDS);
                    TStatusCode code = TStatusCode.findByValue(result.status.statusCode);
                    if (code != TStatusCode.OK) {
                        msg = String.format("Failed to process get kafka partition info in BE %s, err: %s",
                                address, StringUtils.join(result.status.errorMsgs, ","));
                        throw new LoadException(msg);
                    }
                    return result;
                } catch (InterruptedException e) {
                    // Not retry
                    msg = String.format("Got interrupted exception when sending get kafka partition info request to BE %s",
                            address);
                    LOG.warn(msg);
                    Thread.currentThread().interrupt();
                    throw new LoadException(msg);
                } catch (Exception e) {
                    // Retry three times
                    if (e instanceof LoadException) {
                        msg = e.getMessage();
                    } else if (e.getMessage().contains("Unable to validate object")) {
                        msg = String.format("Failed to send get kafka partition info request to BE %s. err: BE is not alive",
                                address);
                    } else {
                        msg = String.format("Failed to send get kafka partition info request to BE %s, err: %s",
                                address, e.getMessage());
                    }

                    LOG.warn("{}, retry: {}", msg, retryTimes);
                    if (++retryTimes > 3 || (retryTimes + 1) * kafkaTimeoutSecond > taskTimeoutSecond) {
                        throw new LoadException(msg);
                    }
                }
            }
        }
    }
}
