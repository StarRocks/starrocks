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

import com.google.api.client.util.Sets;
import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.ColocateTableIndex;
import com.starrocks.common.StarRocksException;
import com.starrocks.connector.BucketProperty;
import com.starrocks.planner.AbstractOlapTableScanNode;
import com.starrocks.planner.PlanNodeId;
import com.starrocks.planner.ScanNode;
import com.starrocks.qe.scheduler.WorkerProvider;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.thrift.TScanRangeLocation;
import com.starrocks.thrift.TScanRangeLocations;
import com.starrocks.thrift.TScanRangeParams;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;

public class ColocatedBackendSelector implements BackendSelector {
    private static final Logger LOG = LogManager.getLogger(ColocatedBackendSelector.class);

    private final AbstractOlapTableScanNode scanNode;
    private final FragmentScanRangeAssignment assignment;
    private final ColocatedBackendSelector.Assignment colocatedAssignment;
    private final boolean isRightOrFullBucketShuffleFragment;
    private final WorkerProvider workerProvider;
    private final BucketSequenceIterator bucketSequenceIterator;

    public ColocatedBackendSelector(AbstractOlapTableScanNode scanNode, FragmentScanRangeAssignment assignment,
                                    ColocatedBackendSelector.Assignment colocatedAssignment,
                                    boolean isRightOrFullBucketShuffleFragment, WorkerProvider workerProvider,
                                    int maxBucketsPerBeToUseBalancerAssignment) {
        this.scanNode = scanNode;
        this.assignment = assignment;
        this.colocatedAssignment = colocatedAssignment;
        this.isRightOrFullBucketShuffleFragment = isRightOrFullBucketShuffleFragment;
        this.workerProvider = workerProvider;
        this.bucketSequenceIterator = createBucketIterator(scanNode, maxBucketsPerBeToUseBalancerAssignment);
    }

    @Override
    public void computeScanRangeAssignment() throws StarRocksException {
        colocatedAssignment.recordAssignedScanNode(scanNode);

        Map<Integer, Long> bucketSeqToWorkerId = colocatedAssignment.seqToWorkerId;
        ColocatedBackendSelector.BucketSeqToScanRange bucketSeqToScanRange = colocatedAssignment.seqToScanRange;

        Iterable<Integer> bucketSeqs = bucketSequenceIterator.createIterable();
        for (Integer bucketSeq : bucketSeqs) {
            List<TScanRangeLocations> locations = scanNode.getBucketSeqToLocations().get(bucketSeq);
            if (!bucketSeqToWorkerId.containsKey(bucketSeq)) {
                // Use the first tablet to represent the locations, calculate the backend assigned to this bucket sequence.
                // In colocation table, all tablets of a bucket sequence have the same locations.
                computeExecAddressForBucketSeq(locations.get(0), bucketSeq);
            }

            List<TScanRangeParams> scanRangeParamsList =
                    bucketSeqToScanRange
                            .computeIfAbsent(bucketSeq, k -> Maps.newHashMap())
                            .computeIfAbsent(scanNode.getId().asInt(), k -> Lists.newArrayList());
            locations.stream()
                    .map(location -> new TScanRangeParams(location.scan_range))
                    .forEach(scanRangeParamsList::add);
        }
        // Because the right table will not send data to the bucket which has been pruned, the right join or full join will get wrong result.
        // Therefore, if this bucket shuffle is right join or full join, we need to add empty bucket scan range which is pruned by predicate,
        // after the last scan node of this fragment is assigned.
        if (isRightOrFullBucketShuffleFragment && colocatedAssignment.isAllScanNodesAssigned()) {
            int bucketNum = colocatedAssignment.bucketNum;

            for (int bucketSeq = 0; bucketSeq < bucketNum; ++bucketSeq) {
                if (!bucketSeqToWorkerId.containsKey(bucketSeq)) {
                    long workerId = workerProvider.selectNextWorker();
                    bucketSeqToWorkerId.put(bucketSeq, workerId);
                }
                if (!bucketSeqToScanRange.containsKey(bucketSeq)) {
                    bucketSeqToScanRange.put(bucketSeq, Maps.newHashMap());
                    bucketSeqToScanRange.get(bucketSeq).put(scanNode.getId().asInt(), Lists.newArrayList());
                }
            }
        }

        // use bucketSeqToScanRange to fill FragmentScanRangeAssignment
        bucketSeqToScanRange.forEach((seq, nodeId2ScanRanges) -> {
            // fill FragmentScanRangeAssignment only when there are scan id in the bucket
            int scanNodeId = scanNode.getId().asInt();
            if (nodeId2ScanRanges.containsKey(scanNodeId)) {
                assignment.putAll(bucketSeqToWorkerId.get(seq), scanNodeId, nodeId2ScanRanges.get(scanNodeId));
            }
        });
    }

    // Make sure each host have average bucket to scan
    private void computeExecAddressForBucketSeq(TScanRangeLocations seqLocation, Integer bucketSeq)
            throws StarRocksException {
        Map<Long, Integer> buckendIdToBucketCountMap = colocatedAssignment.backendIdToBucketCount;
        int minBucketNum = Integer.MAX_VALUE;
        long minBackendId = Long.MAX_VALUE;
        // [Shared-Data Only] The same among the locations on decommissioning nodes, used when no location is
        // available: such a node serves the bucket until StarMgr has handed it over to another node.
        int minDecommissioningBucketNum = Integer.MAX_VALUE;
        long minDecommissioningBackendId = Long.MAX_VALUE;
        List<Long> unavailableDataNodeIds = new ArrayList<>();
        for (TScanRangeLocation location : seqLocation.locations) {
            if (!workerProvider.isDataNodeAvailable(location.getBackend_id())) {
                if (workerProvider.isUsableDecommissioningNode(location.getBackend_id())) {
                    Integer bucketNum = buckendIdToBucketCountMap.getOrDefault(location.backend_id, 0);
                    if (bucketNum < minDecommissioningBucketNum) {
                        minDecommissioningBucketNum = bucketNum;
                        minDecommissioningBackendId = location.backend_id;
                    }
                } else {
                    unavailableDataNodeIds.add(location.getBackend_id());
                }
                continue;
            }

            Integer bucketNum = buckendIdToBucketCountMap.getOrDefault(location.backend_id, 0);
            if (bucketNum < minBucketNum) {
                minBucketNum = bucketNum;
                minBackendId = location.backend_id;
            }
        }
        if (minBackendId == Long.MAX_VALUE && minDecommissioningBackendId != Long.MAX_VALUE) {
            minBucketNum = minDecommissioningBucketNum;
            minBackendId = minDecommissioningBackendId;
        }
        if (minBackendId == Long.MAX_VALUE && workerProvider.allowUsingBackupNode() &&
                !unavailableDataNodeIds.isEmpty()) {
            // [Shared-Data Only] If all locations are in unavailable nodes, a backup node can be selected on behalf of starmgr.
            // Keep the order deterministic, so the same bucket resolves to the same backup on every query.
            Collections.sort(unavailableDataNodeIds);
            long affinityKey = bucketAffinityKey(bucketSeq);
            for (long id : unavailableDataNodeIds) {
                long backupNodeId = workerProvider.selectBackupWorker(id, affinityKey);
                LOG.debug("Select a backup node:{} for node:{}", backupNodeId, id);
                if (backupNodeId > 0) {
                    Integer bucketNum = buckendIdToBucketCountMap.getOrDefault(backupNodeId, 0);
                    if (bucketNum < minBucketNum) {
                        minBucketNum = bucketNum;
                        minBackendId = backupNodeId;
                    }
                    break;
                }
            }
        }

        if (minBackendId == Long.MAX_VALUE) {
            workerProvider.reportDataNodeNotFoundException();
        }

        buckendIdToBucketCountMap.put(minBackendId, minBucketNum + 1);
        workerProvider.selectWorker(minBackendId);
        colocatedAssignment.seqToWorkerId.put(bucketSeq, minBackendId);
        bucketSequenceIterator.useBackend(minBackendId);
    }

    /**
     * The backup affinity key of a bucket: (colocate group id, bucket seq) for a colocated table, so every table of the
     * group sends that bucket to the same backup, and (table id, bucket seq) otherwise. The representative tablet is
     * not used, as it changes with partition pruning.
     */
    private long bucketAffinityKey(int bucketSeq) {
        long tableId = scanNode.getOlapTable().getId();
        ColocateTableIndex colocateTableIndex = GlobalStateMgr.getCurrentState().getColocateTableIndex();
        // Shared-data colocate groups are either hash (StarOS meta group) or range ones. Both lookups return null
        // instead of failing when the table leaves its group concurrently, which falls back to the table id.
        ColocateTableIndex.GroupId groupId = colocateTableIndex.getMetaGroupColocateGroupId(tableId);
        if (groupId == null) {
            groupId = colocateTableIndex.getRangeColocateGroupId(tableId);
        }
        long scopeId = groupId != null ? groupId.grpId : tableId;
        return WorkerProviderHelper.combineAffinityKey(scopeId, bucketSeq);
    }

    public static class BucketSeqToScanRange
            extends HashMap<Integer, Map<Integer, List<TScanRangeParams>>> {
    }

    public static class Assignment {
        public enum ScanRangeType {
            NATIVE,
            NONNATIVE
        }
        private final Map<Integer, Long> seqToWorkerId = Maps.newHashMap();
        // < bucket_seq -> < scan_node_id -> scan_range_params >>
        private final ColocatedBackendSelector.BucketSeqToScanRange seqToScanRange =
                new ColocatedBackendSelector.BucketSeqToScanRange();
        private final Map<Long, Integer> backendIdToBucketCount = Maps.newHashMap();
        private final int bucketNum;
        private final Optional<List<BucketProperty>> bucketProperties;
        private final int numScanNodes;
        private final Set<PlanNodeId> assignedScanNodeIds = Sets.newHashSet();

        public Assignment(int bucketNum, int numScanNodes, Optional<List<BucketProperty>> bucketProperties) {
            this.numScanNodes = numScanNodes;
            this.bucketNum = bucketNum;
            this.bucketProperties = bucketProperties;
        }

        public Map<Integer, Long> getSeqToWorkerId() {
            return seqToWorkerId;
        }

        public ColocatedBackendSelector.BucketSeqToScanRange getSeqToScanRange() {
            return seqToScanRange;
        }

        public int getBucketNum() {
            return bucketNum;
        }

        public Optional<List<BucketProperty>> getBucketProperties() {
            return bucketProperties;
        }

        public boolean isNative() {
            return bucketProperties.isEmpty();
        }

        public void recordAssignedScanNode(ScanNode scanNode) {
            assignedScanNodeIds.add(scanNode.getId());
        }

        public boolean isAllScanNodesAssigned() {
            return assignedScanNodeIds.size() == numScanNodes;
        }
    }

    /**
     * Decide whether to use {@link BalancerBucketSequenceIterator}.
     *
     * <p> The time complexity of {@link BalancerBucketSequenceIterator} is {@code numBucketsPerBe} times that of
     * {@link NormalBucketSequenceIterator}, so only use {@link BalancerBucketSequenceIterator} when  {@code numBucketsPerBe} is
     * smaller than the parameter {@code maxBucketsPerBeToUseBalancerAssignment}.
     */
    private static BucketSequenceIterator createBucketIterator(AbstractOlapTableScanNode scanNode,
                                                               int maxBucketsPerBeToUseBalancerAssignment) {
        if (maxBucketsPerBeToUseBalancerAssignment <= 0) {
            return new NormalBucketSequenceIterator(scanNode);
        }

        boolean hasMultiReplications = false;
        int numTotalBuckets = 0;
        Set<Long> backends = Sets.newHashSet();
        for (Integer bucket : scanNode.getBucketSeqToLocations().keySet()) {
            List<TScanRangeLocations> bucketLocations = scanNode.getBucketSeqToLocations().get(bucket);
            if (bucketLocations.isEmpty()) {
                continue;
            }

            TScanRangeLocations firstTablet = bucketLocations.get(0);
            for (TScanRangeLocation location : firstTablet.getLocations()) {
                backends.add(location.getBackend_id());
            }
            numTotalBuckets += firstTablet.getLocationsSize();
            hasMultiReplications |= firstTablet.getLocationsSize() > 1;
        }

        boolean useBalancerAssignment =
                hasMultiReplications && numTotalBuckets <= maxBucketsPerBeToUseBalancerAssignment * backends.size();
        if (useBalancerAssignment) {
            return new BalancerBucketSequenceIterator(scanNode);
        } else {
            return new NormalBucketSequenceIterator(scanNode);
        }
    }

    /**
     * Define the order of traversing the bucket sequences.
     * Upon reaching each bucket sequence, the backend to assign it will be decided.
     */
    private interface BucketSequenceIterator extends Iterator<Integer> {
        default Iterable<Integer> createIterable() {
            return () -> this;
        }

        /**
         * Record a bucket is assigned to a backend.
         *
         * @param backendId the id of this backend.
         */
        void useBackend(Long backendId);
    }

    /**
     * This iterator does not care about the order of bucket sequences.
     * It just uses the order from the keys of the hash map {@code bucketSeq2locations}.
     */
    private static class NormalBucketSequenceIterator implements BucketSequenceIterator {
        private final Iterator<Integer> iterator;

        public NormalBucketSequenceIterator(AbstractOlapTableScanNode scanNode) {
            this.iterator = scanNode.getBucketSeqToLocations().keySet().iterator();
        }

        @Override
        public void useBackend(Long backendId) {
            // Do nothing.
        }

        @Override
        public boolean hasNext() {
            return iterator.hasNext();
        }

        @Override
        public Integer next() {
            return iterator.next();
        }
    }

    /**
     * It gives priority to selecting the bucket sequence with the highest sum of selection counts for backends where its
     * replicas are located.
     *
     * <p> A high value indicates that some backends used by this bucket sequence might have been assigned a substantial number
     * of bucket sequences already, so it's advisable to assign this bucket sequence to the other backends as soon as possible.
     *
     * <p> For example, assume that there are 4 buckets (a~d) and 4 BEs (1~4), and the distribution of buckets is as follows:
     * <ul>
     *     <li> a: 1, 3
     *     <li> b: 4, 2
     *     <li> c: 3, 2
     *     <li> d: 4, 1
     * </ul>
     * <p>
     * By using {@link NormalBucketSequenceIterator}, the traverse order of the bucket sequences is a, b, c, d, and the result is
     * as follows:
     * <ul>
     *     <li> a: 1
     *     <li> b: 4
     *     <li> c: 3
     *     <li> d: 4 (here, both the backend #4 and #1 have already been selected once, resulting in either backend #4 or #1
     *     being responsible for two bucket sequences, while backend #2 remains unassigned any bucket sequence.)
     * </ul>
     * <p>
     * By using {@link BalancerBucketSequenceIterator}, the traverse order of the bucket sequences is a, d, b, c, and the result
     * is as follows:
     * <ul>
     *     <li> a: 1
     *     <li> d: 4
     *     <li> b: 2
     *     <li> c: 3
     * </ul>
     *
     * <p> The time complexity of {@link #useBackend} is O(numBucketsPerBE), because it must update the counter backendUsedTimes
     * of all the bucket sequences in this backend. Therefore, it is only used when numBucketsPerBE is small enough.
     *
     * @see SessionVariable#getMaxBucketsPerBeToUseBalancerAssignment()
     */
    private static class BalancerBucketSequenceIterator implements BucketSequenceIterator {
        private final Map<Long, Set<Integer>> backendToBuckets;
        private final Map<Integer, Integer> bucketToBackendUsedTimes;
        private final NavigableSet<Integer> buckets;

        public BalancerBucketSequenceIterator(AbstractOlapTableScanNode scanNode) {
            ArrayListMultimap<Integer, TScanRangeLocations> bucketToLocations = scanNode.getBucketSeqToLocations();

            this.backendToBuckets = Maps.newHashMap();
            this.bucketToBackendUsedTimes = Maps.newHashMap();
            this.buckets = new TreeSet<>(Comparator
                    .comparing((Function<Integer, Integer>) bucketToBackendUsedTimes::get)
                    .thenComparing(Function.identity()));

            for (Integer bucket : bucketToLocations.keySet()) {
                this.bucketToBackendUsedTimes.put(bucket, 0);
                this.buckets.add(bucket);

                List<TScanRangeLocations> bucketLocations = bucketToLocations.get(bucket);
                if (bucketLocations.isEmpty()) {
                    continue;
                }

                TScanRangeLocations firstTablet = bucketLocations.get(0);
                for (TScanRangeLocation location : firstTablet.getLocations()) {
                    backendToBuckets.computeIfAbsent(location.getBackend_id(), k -> new HashSet<>()).add(bucket);
                }
            }
        }

        @Override
        public void useBackend(Long backendId) {
            Set<Integer> bucketsOfBackend = backendToBuckets.get(backendId);
            if (bucketsOfBackend == null) {
                return;
            }

            for (Integer bucket : bucketsOfBackend) {
                if (!buckets.remove(bucket)) {
                    continue;
                }

                bucketToBackendUsedTimes.compute(bucket, (k, prevTimes) -> {
                    if (prevTimes == null) {
                        return 1;
                    }
                    return prevTimes + 1;
                });
                buckets.add(bucket);
            }
        }

        @Override
        public boolean hasNext() {
            return !buckets.isEmpty();
        }

        @Override
        public Integer next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            return buckets.pollLast();
        }
    }

}
