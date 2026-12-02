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

import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Commits the consumer group offsets of the committed coordinated rounds of a Kafka routine load job, which tools that
 * monitor the lag of the group read. Best effort, like the commit a BE makes after a classic task.
 *
 * <p>The rounds of a job overlap, so a round can get here after the round after it, and a slow group coordinator would
 * hold a thread for every round. A partition therefore keeps the offset of the newest round that offered one, by txn
 * id: the rounds begin their txns in their order and commit in it. One commit of the job runs at a time, on the
 * threads of the routine load task scheduler, with all the offsets offered since the one before. The offsets of a round
 * go to the consumer group of the source its scan ranges were built from, its brokers, topic and group.id: an ALTER of
 * the paused job may change them while a round finishes. The rounds of one group are ordered by their txns whatever
 * else the ALTER changed, such as the client.id, and a commit connects with the source of the newest round that offered
 * offsets to the group.
 */
class ConsumerGroupOffsetCommitter {
    private static final Logger LOG = LogManager.getLogger(ConsumerGroupOffsetCommitter.class);
    private static final String GROUP_ID = "group.id";
    // the groups whose newest offsets are kept; beyond them the oldest one with nothing to commit is forgotten
    @VisibleForTesting
    static final int MAX_GROUPS = 4;

    // the Kafka source a round consumed: what its scan ranges were built from
    record Source(String brokerList, String topic, ImmutableMap<String, String> properties) {
    }

    // the consumer group a source commits to
    private record Group(String brokerList, String topic, String groupId) {
        private static Group of(Source source) {
            return new Group(source.brokerList(), source.topic(), source.properties().get(GROUP_ID));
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
        private boolean pending = true;

        private PartitionOffset(long offset, long txnId) {
            this.offset = offset;
            this.txnId = txnId;
        }
    }

    private static final class GroupOffsets {
        private final Map<Integer, PartitionOffset> partitions = new HashMap<>();
        // from the newest round that offered offsets: its txn, the source it consumed, the job's name, the node most
        // likely to pool a consumer of the job, and the job's compute resource
        private long newestTxnId = -1L;
        private Source source;
        private String jobName;
        private long nodeId;
        private ComputeResource computeResource;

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
                    groupOffsets.partitions.put(entry.getKey(), new PartitionOffset(entry.getValue(), txnId));
                    moved = true;
                }
            }
            if (txnId > groupOffsets.newestTxnId) {
                groupOffsets.newestTxnId = txnId;
                groupOffsets.source = source;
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

    // Called with this locked before a new group is added.
    private void forgetOldGroup() {
        if (groups.size() < MAX_GROUPS) {
            return;
        }
        Iterator<GroupOffsets> iterator = groups.values().iterator();
        while (iterator.hasNext()) {
            if (!iterator.next().hasPending()) {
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
                }
            }
        }
    }

    // Takes the pending offsets of one group, or stops committing when nothing is pending.
    private synchronized Batch takePending() {
        for (GroupOffsets groupOffsets : groups.values()) {
            Map<Integer, Long> offsets = new HashMap<>();
            for (Map.Entry<Integer, PartitionOffset> partition : groupOffsets.partitions.entrySet()) {
                if (partition.getValue().pending) {
                    offsets.put(partition.getKey(), partition.getValue().offset);
                    partition.getValue().pending = false;
                }
            }
            if (!offsets.isEmpty()) {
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
