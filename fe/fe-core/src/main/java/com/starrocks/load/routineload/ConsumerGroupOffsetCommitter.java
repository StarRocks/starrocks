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
import com.starrocks.common.util.KafkaUtil;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Commits the consumer group offsets of the committed coordinated rounds of a Kafka routine load job, which tools that
 * monitor the lag of the group read. Best effort, like the commit a BE makes after a classic task.
 *
 * <p>The rounds of a job overlap, so a round can get here after the round after it, and a slow group coordinator would
 * hold a thread for every round. A partition therefore keeps the offset of the newest round that offered one, by txn
 * id: the rounds begin their txns in their order and commit in it. One commit of the job runs at a time, on the
 * threads of the routine load task scheduler, with all the offsets offered since the one before. The offsets of a round
 * go to the consumer group of the source its scan ranges were built from: the brokers the BE connects to, the topic and
 * the group.id. An ALTER of the paused job may change them while a round finishes. The rounds of one group are ordered
 * by their txns whatever else the ALTER changed, such as the client.id, the credentials or the order of the brokers. The
 * BE of a round that ran in the classic way commits that round's offsets itself; the round is recorded here too, so that
 * the offsets of the rounds before it do not move the group back past it, and its offsets are committed again after a
 * commit of those rounds that was on its way already. A commit connects with the source of the newest round of the
 * group, whichever way it ran, through the node and the compute resource of the newest round that offered offsets: a
 * node of a round that ran in the classic way may be of a version without the commit request.
 */
class ConsumerGroupOffsetCommitter {
    private static final Logger LOG = LogManager.getLogger(ConsumerGroupOffsetCommitter.class);
    private static final String GROUP_ID = "group.id";
    // the client properties that name the brokers in place of the broker list: the BE sets them after it, in this
    // order, so the last one present wins
    private static final List<String> BROKER_PROPERTIES = List.of("bootstrap.servers", "metadata.broker.list");
    // the groups whose newest offsets are kept; beyond them the oldest one with nothing to commit is forgotten
    @VisibleForTesting
    static final int MAX_GROUPS = 4;

    // the Kafka source a round consumed: what its scan ranges were built from
    record Source(String brokerList, String topic, ImmutableMap<String, String> properties) {
    }

    // the consumer group a source commits to: the brokers the BE connects to, in any order, the topic and the group.id
    private record Group(String brokers, String topic, String groupId) {
        private static Group of(Source source) {
            return new Group(brokersOf(source), source.topic(), source.properties().get(GROUP_ID));
        }

        private static String brokersOf(Source source) {
            String brokers = source.brokerList();
            for (String property : BROKER_PROPERTIES) {
                String value = source.properties().get(property);
                if (value != null) {
                    brokers = value;
                }
            }
            List<String> sorted = new ArrayList<>();
            if (brokers != null) {
                for (String broker : brokers.split(",")) {
                    if (!broker.isBlank()) {
                        sorted.add(broker.trim());
                    }
                }
            }
            Collections.sort(sorted);
            return String.join(",", sorted);
        }
    }

    // the offsets to commit to one group, with what the commit needs
    private record Batch(Source source, Map<Integer, Long> offsets, String jobName, long nodeId,
                         ComputeResource computeResource) {
    }

    // the newest offset offered for a partition of a group, the txn of the round it came from, and whether it is
    // still to be committed
    private static final class PartitionOffset {
        private final long offset;
        private final long txnId;
        private boolean pending;

        private PartitionOffset(long offset, long txnId, boolean pending) {
            this.offset = offset;
            this.txnId = txnId;
            this.pending = pending;
        }
    }

    private static final class GroupOffsets {
        private final Map<Integer, PartitionOffset> partitions = new HashMap<>();
        // the txn of the newest round of the group, whichever way it ran, and the source it consumed
        private long newestTxnId = -1L;
        private Source source;
        // from the newest round that offered offsets, which ran coordinated: its txn, the job's name, the node most
        // likely to pool a consumer of the job, which takes the commit request, and the job's compute resource. A
        // group has offsets to commit only once a round offered some.
        private long newestOfferTxnId = -1L;
        private String jobName;
        private long nodeId;
        private ComputeResource computeResource;

        private void onSource(Source source, long txnId) {
            if (txnId > newestTxnId) {
                this.newestTxnId = txnId;
                this.source = source;
            }
        }

        private boolean hasPending() {
            for (PartitionOffset offset : partitions.values()) {
                if (offset.pending) {
                    return true;
                }
            }
            return false;
        }
    }

    // the groups in the order they were first offered; guarded by this
    private final Map<Group, GroupOffsets> groups = new LinkedHashMap<>();
    // whether a scheduler thread commits what is pending; guarded by this
    private boolean committing = false;
    // the group and the partitions of the commit on its way to Kafka, if any; guarded by this
    private Group inFlightGroup;
    private Set<Integer> inFlightPartitions = Set.of();

    /**
     * Offers the last consumed offset of each partition that a committed round moved, with the txn of the round, the
     * source it consumed, the node most likely to pool a consumer of the job, and the job's compute resource. Returns
     * at once.
     */
    void offer(String jobName, Source source, long txnId, Map<Integer, Long> offsets, long nodeId,
               ComputeResource computeResource) {
        synchronized (this) {
            Group group = Group.of(source);
            GroupOffsets groupOffsets = groups.get(group);
            if (groupOffsets == null) {
                forgetOldGroup();
                groupOffsets = new GroupOffsets();
                groups.put(group, groupOffsets);
            }
            boolean moved = false;
            for (Map.Entry<Integer, Long> entry : offsets.entrySet()) {
                PartitionOffset current = groupOffsets.partitions.get(entry.getKey());
                // the offsets of a round older than the newest one that offered would move the group back
                if (current == null || current.txnId < txnId) {
                    groupOffsets.partitions.put(entry.getKey(), new PartitionOffset(entry.getValue(), txnId, true));
                    moved = true;
                }
            }
            groupOffsets.onSource(source, txnId);
            if (txnId > groupOffsets.newestOfferTxnId) {
                groupOffsets.newestOfferTxnId = txnId;
                groupOffsets.jobName = jobName;
                groupOffsets.nodeId = nodeId;
                groupOffsets.computeResource = computeResource;
            }
            if (!moved || committing) {
                return;
            }
            committing = true;
        }
        if (!GlobalStateMgr.getCurrentState().getRoutineLoadTaskScheduler().tryExecute(this::commitPending)) {
            // The scheduler is stopped, as after a demotion: what is pending goes with the next offer.
            synchronized (this) {
                committing = false;
            }
        }
    }

    /**
     * Records that the node of the round of txn {@code txnId} commits {@code offsets}, the last consumed offset of each
     * partition, to the consumer group of {@code source} itself, as the BE of a round that ran in the classic way does
     * once its txn committed. The offsets of the rounds before it, still pending or offered later, would move the group
     * back past them, so they are dropped. A commit of those rounds that is on its way already may still reach the group
     * after the node's: the node's offsets of its partitions are committed again once it returns, with the source of the
     * newest round, whose credentials may be newer than those of the commit on its way.
     */
    synchronized void onOffsetsCommittedByNode(Source source, long txnId, Map<Integer, Long> offsets) {
        Group group = Group.of(source);
        GroupOffsets groupOffsets = groups.get(group);
        if (groupOffsets == null) {
            forgetOldGroup();
            groupOffsets = new GroupOffsets();
            groups.put(group, groupOffsets);
        }
        boolean commitOnItsWay = group.equals(inFlightGroup);
        for (Map.Entry<Integer, Long> entry : offsets.entrySet()) {
            PartitionOffset current = groupOffsets.partitions.get(entry.getKey());
            if (current == null || current.txnId < txnId) {
                // the node commits it, so only a commit on its way could move the group back past it
                boolean pending = commitOnItsWay && inFlightPartitions.contains(entry.getKey());
                groupOffsets.partitions.put(entry.getKey(), new PartitionOffset(entry.getValue(), txnId, pending));
            }
        }
        groupOffsets.onSource(source, txnId);
    }

    // Called with this locked before a new group is added. The group of the commit on its way stays, since a node may
    // record offsets to commit again after it.
    private void forgetOldGroup() {
        if (groups.size() < MAX_GROUPS) {
            return;
        }
        Iterator<Map.Entry<Group, GroupOffsets>> iterator = groups.entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<Group, GroupOffsets> group = iterator.next();
            if (!group.getValue().hasPending() && !group.getKey().equals(inFlightGroup)) {
                iterator.remove();
                return;
            }
        }
    }

    // Commits what is pending, one group at a time, until nothing is.
    private void commitPending() {
        boolean idle = false;
        try {
            for (Batch batch = takePending(); batch != null; batch = takePending()) {
                try {
                    KafkaUtil.commitOffsets(batch.source().brokerList(), batch.source().topic(),
                            batch.source().properties(), batch.offsets(), batch.nodeId(), batch.computeResource());
                } catch (Exception e) {
                    LOG.warn("failed to commit the consumer group offsets of routine load job {}: {}",
                            batch.jobName(), e.getMessage());
                }
            }
            idle = true;
        } finally {
            if (!idle) {
                // The thread failed with an error: the next offer commits what is pending.
                synchronized (this) {
                    committing = false;
                    inFlightGroup = null;
                    inFlightPartitions = Set.of();
                }
            }
        }
    }

    // Takes the pending offsets of one group, which are on their way to Kafka until the next call, or stops committing
    // when nothing is pending.
    private synchronized Batch takePending() {
        inFlightGroup = null;
        inFlightPartitions = Set.of();
        for (Map.Entry<Group, GroupOffsets> group : groups.entrySet()) {
            GroupOffsets groupOffsets = group.getValue();
            Map<Integer, Long> offsets = new HashMap<>();
            for (Map.Entry<Integer, PartitionOffset> partition : groupOffsets.partitions.entrySet()) {
                if (partition.getValue().pending) {
                    offsets.put(partition.getKey(), partition.getValue().offset);
                    partition.getValue().pending = false;
                }
            }
            if (!offsets.isEmpty()) {
                inFlightGroup = group.getKey();
                inFlightPartitions = Set.copyOf(offsets.keySet());
                return new Batch(groupOffsets.source, offsets, groupOffsets.jobName, groupOffsets.nodeId,
                        groupOffsets.computeResource);
            }
        }
        committing = false;
        return null;
    }

    @VisibleForTesting
    synchronized boolean isCommitting() {
        return committing;
    }
}
