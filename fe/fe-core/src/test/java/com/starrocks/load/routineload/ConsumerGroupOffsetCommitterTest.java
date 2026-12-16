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

import com.google.common.collect.ImmutableMap;
import com.starrocks.common.LoadException;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.KafkaUtil;
import com.starrocks.server.WarehouseManager;
import com.starrocks.warehouse.cngroup.ComputeResource;
import com.starrocks.warehouse.cngroup.WarehouseComputeResource;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

public class ConsumerGroupOffsetCommitterTest {
    private static final ConsumerGroupOffsetCommitter.Source SOURCE = new ConsumerGroupOffsetCommitter.Source(
            "127.0.0.1:9092", "topic1", ImmutableMap.of("group.id", "group1"));
    private static final ComputeResource RESOURCE = WarehouseManager.DEFAULT_RESOURCE;

    // the commits that reached Kafka: the brokers, the group, the client, the password and the offsets of each, and the
    // node and the compute resource it went through
    private final List<String> brokers = new CopyOnWriteArrayList<>();
    private final List<String> groups = new CopyOnWriteArrayList<>();
    private final List<String> clients = new CopyOnWriteArrayList<>();
    private final List<String> passwords = new CopyOnWriteArrayList<>();
    private final List<Map<Integer, Long>> commits = new CopyOnWriteArrayList<>();
    private final List<Long> nodes = new CopyOnWriteArrayList<>();
    private final List<ComputeResource> resources = new CopyOnWriteArrayList<>();
    private final AtomicInteger running = new AtomicInteger();
    private final AtomicInteger mostRunning = new AtomicInteger();
    // the next commit waits for it, when set
    private volatile CountDownLatch holdNextCommit;
    // the next commit fails, when set
    private volatile boolean failNextCommit;
    // whether the scheduler is stopped, and whether it runs the commits on threads of their own or in the caller
    private volatile boolean schedulerStopped;
    private volatile boolean commitOnThreads;

    @BeforeEach
    public void setUp() {
        new MockUp<RoutineLoadTaskScheduler>() {
            @Mock
            public boolean tryExecute(Runnable task) {
                if (schedulerStopped) {
                    return false;
                }
                if (commitOnThreads) {
                    Thread thread = new Thread(task, "consumer group offset commit");
                    thread.setDaemon(true);
                    thread.start();
                } else {
                    task.run();
                }
                return true;
            }
        };
        new MockUp<KafkaUtil>() {
            @Mock
            public void commitOffsets(String brokerList, String topic, ImmutableMap<String, String> properties,
                                      Map<Integer, Long> offsets, long nodeId, ComputeResource computeResource)
                    throws LoadException {
                mostRunning.accumulateAndGet(running.incrementAndGet(), Math::max);
                try {
                    CountDownLatch hold = holdNextCommit;
                    if (hold != null) {
                        holdNextCommit = null;
                        try {
                            hold.await(30, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    if (failNextCommit) {
                        failNextCommit = false;
                        throw new LoadException("the group coordinator is not available");
                    }
                    brokers.add(brokerList);
                    groups.add(properties.get("group.id"));
                    clients.add(String.valueOf(properties.get("client.id")));
                    passwords.add(String.valueOf(properties.get("sasl.password")));
                    commits.add(new HashMap<>(offsets));
                    nodes.add(nodeId);
                    resources.add(computeResource);
                } finally {
                    running.decrementAndGet();
                }
            }
        };
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 10000;
        while (!condition.getAsBoolean() && System.currentTimeMillis() < deadline) {
            Thread.sleep(1);
        }
        Assertions.assertTrue(condition.getAsBoolean());
    }

    // A round that reaches the committer after a newer round of the job, as overlapping rounds can, does not move the
    // group back: a partition keeps the offset of the newest round that moved it.
    @Test
    public void testAnOlderRoundDoesNotMoveTheGroupBack() {
        ConsumerGroupOffsetCommitter committer = new ConsumerGroupOffsetCommitter();
        committer.offer("job", SOURCE, 2, Map.of(0, 20L, 1, 7L), 1, RESOURCE);
        // partition 2 only the older round moved
        committer.offer("job", SOURCE, 1, Map.of(0, 10L, 2, 3L), 1, RESOURCE);

        Assertions.assertEquals(List.of(Map.of(0, 20L, 1, 7L), Map.of(2, 3L)), commits);
        Assertions.assertFalse(committer.isCommitting());
    }

    // One commit of a job runs at a time, however many rounds commit meanwhile, and the next one carries the newest
    // offsets of every partition: a slow group coordinator holds one thread of the job rather than one for every round.
    @Test
    public void testOneCommitRunsAtATimeWithTheNewestOffsets() throws Exception {
        commitOnThreads = true;
        CountDownLatch hold = new CountDownLatch(1);
        holdNextCommit = hold;
        ConsumerGroupOffsetCommitter committer = new ConsumerGroupOffsetCommitter();
        committer.offer("job", SOURCE, 1, Map.of(0, 10L), 1, RESOURCE);
        await(() -> running.get() == 1);
        committer.offer("job", SOURCE, 2, Map.of(0, 20L), 1, RESOURCE);
        committer.offer("job", SOURCE, 3, Map.of(0, 30L, 1, 5L), 1, RESOURCE);
        Assertions.assertTrue(committer.isCommitting());
        hold.countDown();
        await(() -> !committer.isCommitting());

        Assertions.assertEquals(List.of(Map.of(0, 10L), Map.of(0, 30L, 1, 5L)), commits);
        Assertions.assertEquals(1, mostRunning.get());
    }

    // The offsets of a round go to the source it consumed, also once an ALTER changed the brokers and the group: the
    // offsets of the two sources do not mix.
    @Test
    public void testEachRoundCommitsToTheSourceItConsumed() {
        ConsumerGroupOffsetCommitter.Source altered = new ConsumerGroupOffsetCommitter.Source(
                "127.0.0.2:9092", "topic1", ImmutableMap.of("group.id", "group2"));
        ConsumerGroupOffsetCommitter committer = new ConsumerGroupOffsetCommitter();
        committer.offer("job", SOURCE, 1, Map.of(0, 10L), 1, RESOURCE);
        committer.offer("job", altered, 2, Map.of(0, 3L), 1, RESOURCE);

        Assertions.assertEquals(List.of("127.0.0.1:9092", "127.0.0.2:9092"), brokers);
        Assertions.assertEquals(List.of("group1", "group2"), groups);
        Assertions.assertEquals(List.of(Map.of(0, 10L), Map.of(0, 3L)), commits);
    }

    // An ALTER that changes only a client property of the source, such as client.id, leaves the group the rounds
    // commit to: a round from before it that reaches the committer after a newer round does not move the group back,
    // and the commits connect with the source of the newer round.
    @Test
    public void testAnOlderRoundDoesNotMoveTheGroupBackAfterAClientPropertyChanged() {
        ConsumerGroupOffsetCommitter.Source before = new ConsumerGroupOffsetCommitter.Source(
                "127.0.0.1:9092", "topic1", ImmutableMap.of("group.id", "group1", "client.id", "a"));
        ConsumerGroupOffsetCommitter.Source after = new ConsumerGroupOffsetCommitter.Source(
                "127.0.0.1:9092", "topic1", ImmutableMap.of("group.id", "group1", "client.id", "b"));
        ConsumerGroupOffsetCommitter committer = new ConsumerGroupOffsetCommitter();
        committer.offer("job", after, 2, Map.of(0, 20L), 1, RESOURCE);
        // partition 1 only the older round moved
        committer.offer("job", before, 1, Map.of(0, 10L, 1, 5L), 1, RESOURCE);

        Assertions.assertEquals(List.of(Map.of(0, 20L), Map.of(1, 5L)), commits);
        Assertions.assertEquals(List.of("group1", "group1"), groups);
        Assertions.assertEquals(List.of("b", "b"), clients);
    }

    // The BE of a round that ran in the classic way commits the round's offsets itself: the offsets of the rounds before
    // it do not move the group back past them, whether they wait to be committed or reach the committer only later,
    // while those of the partitions it did not commit, and of a round after it, still go to the group. A commit of the
    // rounds before it that was on its way may land after the BE's, so the BE's offsets of that commit's partitions
    // are committed again once it returns.
    @Test
    public void testOlderRoundsDoNotMoveTheGroupBackPastARoundItsNodeCommitted() throws Exception {
        commitOnThreads = true;
        CountDownLatch hold = new CountDownLatch(1);
        holdNextCommit = hold;
        ConsumerGroupOffsetCommitter committer = new ConsumerGroupOffsetCommitter();
        committer.offer("job", SOURCE, 1, Map.of(0, 10L), 1, RESOURCE);
        await(() -> running.get() == 1);
        // round 2 waits behind the commit of round 1
        committer.offer("job", SOURCE, 2, Map.of(0, 20L, 1, 8L), 1, RESOURCE);
        // round 4 ran in the classic way, and its BE committed partitions 0 and 1 while the commit of round 1 was on
        // its way
        committer.onOffsetsCommittedByNode(SOURCE, 4, Map.of(0, 40L, 1, 41L));
        // round 3 reaches the committer only now
        committer.offer("job", SOURCE, 3, Map.of(0, 30L, 2, 6L), 1, RESOURCE);
        hold.countDown();
        await(() -> !committer.isCommitting());
        // round 4's offset of partition 0 again, after the commit of round 1; the BE's own commit of partition 1 stays
        Assertions.assertEquals(List.of(Map.of(0, 10L), Map.of(0, 40L, 2, 6L)), commits);

        committer.offer("job", SOURCE, 5, Map.of(0, 50L), 1, RESOURCE);
        await(() -> commits.size() == 3 && !committer.isCommitting());
        Assertions.assertEquals(Map.of(0, 50L), commits.get(2));
    }

    // The BE's commit of a classic round while no commit of the group is on its way is not repeated, and the offsets of
    // an older round that come later do not move the group back past it.
    @Test
    public void testANodeCommitWithNoCommitOnItsWayIsNotRepeated() {
        ConsumerGroupOffsetCommitter committer = new ConsumerGroupOffsetCommitter();
        committer.offer("job", SOURCE, 1, Map.of(0, 10L), 1, RESOURCE);
        committer.onOffsetsCommittedByNode(SOURCE, 3, Map.of(0, 30L));
        committer.offer("job", SOURCE, 2, Map.of(0, 20L, 1, 5L), 1, RESOURCE);

        Assertions.assertEquals(List.of(Map.of(0, 10L), Map.of(1, 5L)), commits);
        Assertions.assertFalse(committer.isCommitting());
    }

    // An ALTER of the paused job may replace the credentials of a source: the BE's offsets committed again after a
    // commit of the rounds before it connect with the source of the classic round. They go through the node and the
    // compute resource of the coordinated round, whose node takes the commit request, as a classic task's may not.
    @Test
    public void testANodeCommitIsRepeatedWithTheSourceOfItsRound() throws Exception {
        ConsumerGroupOffsetCommitter.Source before = new ConsumerGroupOffsetCommitter.Source(
                "127.0.0.1:9092", "topic1", ImmutableMap.of("group.id", "group1", "sasl.password", "old"));
        ConsumerGroupOffsetCommitter.Source after = new ConsumerGroupOffsetCommitter.Source(
                "127.0.0.1:9092", "topic1", ImmutableMap.of("group.id", "group1", "sasl.password", "new"));
        ComputeResource roundResource = WarehouseComputeResource.of(2);
        commitOnThreads = true;
        CountDownLatch hold = new CountDownLatch(1);
        holdNextCommit = hold;
        ConsumerGroupOffsetCommitter committer = new ConsumerGroupOffsetCommitter();
        committer.offer("job", before, 1, Map.of(0, 10L), 3, roundResource);
        await(() -> running.get() == 1);
        // round 2 ran in the classic way, after the ALTER, and its BE committed partition 0 while the commit of round 1
        // was on its way
        committer.onOffsetsCommittedByNode(after, 2, Map.of(0, 20L));
        hold.countDown();
        await(() -> commits.size() == 2 && !committer.isCommitting());

        Assertions.assertEquals(List.of(Map.of(0, 10L), Map.of(0, 20L)), commits);
        Assertions.assertEquals(List.of("old", "new"), passwords);
        Assertions.assertEquals(List.of(3L, 3L), nodes);
        Assertions.assertEquals(List.of(roundResource, roundResource), resources);
    }

    // The offsets of an older round that reach the committer after the BE's commit of a classic round, for a partition
    // that the BE did not commit, connect with the source of the classic round too, the newest of the group, through
    // the node and the compute resource of the round that offered them.
    @Test
    public void testAnOlderRoundCommitsWithTheSourceOfANewerClassicRound() {
        ConsumerGroupOffsetCommitter.Source before = new ConsumerGroupOffsetCommitter.Source(
                "127.0.0.1:9092", "topic1", ImmutableMap.of("group.id", "group1", "sasl.password", "old"));
        ConsumerGroupOffsetCommitter.Source after = new ConsumerGroupOffsetCommitter.Source(
                "127.0.0.1:9092", "topic1", ImmutableMap.of("group.id", "group1", "sasl.password", "new"));
        ComputeResource roundResource = WarehouseComputeResource.of(2);
        ConsumerGroupOffsetCommitter committer = new ConsumerGroupOffsetCommitter();
        committer.onOffsetsCommittedByNode(after, 3, Map.of(0, 30L));
        committer.offer("job", before, 2, Map.of(0, 20L, 1, 5L), 3, roundResource);

        Assertions.assertEquals(List.of(Map.of(1, 5L)), commits);
        Assertions.assertEquals(List.of("new"), passwords);
        Assertions.assertEquals(List.of(3L), nodes);
        Assertions.assertEquals(List.of(roundResource), resources);
    }

    // The brokers of a source in another order, or with spaces, name the same group: a round from before an ALTER that
    // only reordered them does not move the group back, and the commits connect with the source of the newer round.
    @Test
    public void testTheBrokersOfAGroupMayComeInAnyOrder() {
        ConsumerGroupOffsetCommitter.Source before = new ConsumerGroupOffsetCommitter.Source(
                "127.0.0.1:9092,127.0.0.2:9092", "topic1", ImmutableMap.of("group.id", "group1"));
        ConsumerGroupOffsetCommitter.Source after = new ConsumerGroupOffsetCommitter.Source(
                "127.0.0.2:9092, 127.0.0.1:9092", "topic1", ImmutableMap.of("group.id", "group1"));
        ConsumerGroupOffsetCommitter committer = new ConsumerGroupOffsetCommitter();
        committer.offer("job", after, 2, Map.of(0, 20L), 1, RESOURCE);
        // partition 1 only the older round moved
        committer.offer("job", before, 1, Map.of(0, 10L, 1, 5L), 1, RESOURCE);

        Assertions.assertEquals(List.of(Map.of(0, 20L), Map.of(1, 5L)), commits);
        Assertions.assertEquals(List.of("127.0.0.2:9092, 127.0.0.1:9092", "127.0.0.2:9092, 127.0.0.1:9092"), brokers);
    }

    // The BE connects to the brokers that a bootstrap.servers property names in place of the broker list: a source with
    // the same broker list and another bootstrap.servers commits to another group, so the offsets of the two neither
    // mix nor order each other.
    @Test
    public void testABootstrapServersPropertyNamesTheBrokersOfTheGroup() {
        ConsumerGroupOffsetCommitter.Source altered = new ConsumerGroupOffsetCommitter.Source("127.0.0.1:9092",
                "topic1", ImmutableMap.of("group.id", "group1", "bootstrap.servers", "127.0.0.3:9092"));
        ConsumerGroupOffsetCommitter committer = new ConsumerGroupOffsetCommitter();
        committer.offer("job", altered, 2, Map.of(0, 20L), 1, RESOURCE);
        committer.offer("job", SOURCE, 1, Map.of(0, 10L), 1, RESOURCE);

        Assertions.assertEquals(List.of(Map.of(0, 20L), Map.of(0, 10L)), commits);
        Assertions.assertEquals(List.of("group1", "group1"), groups);
    }

    // While the scheduler is stopped, as after a demotion, the offsets wait, and go with the next offer.
    @Test
    public void testOffsetsOfferedWhileTheSchedulerIsStoppedGoWithTheNextOffer() {
        ConsumerGroupOffsetCommitter committer = new ConsumerGroupOffsetCommitter();
        schedulerStopped = true;
        committer.offer("job", SOURCE, 1, Map.of(0, 10L), 1, RESOURCE);
        Assertions.assertFalse(committer.isCommitting());
        Assertions.assertTrue(commits.isEmpty());

        schedulerStopped = false;
        committer.offer("job", SOURCE, 2, Map.of(1, 5L), 1, RESOURCE);
        Assertions.assertEquals(List.of(Map.of(0, 10L, 1, 5L)), commits);
    }

    // A failed commit is best effort, like the commit of a BE after a classic task: the next rounds commit again.
    @Test
    public void testAFailedCommitDoesNotStopTheNextOnes() {
        ConsumerGroupOffsetCommitter committer = new ConsumerGroupOffsetCommitter();
        failNextCommit = true;
        committer.offer("job", SOURCE, 1, Map.of(0, 10L), 1, RESOURCE);
        Assertions.assertTrue(commits.isEmpty());
        Assertions.assertFalse(committer.isCommitting());

        committer.offer("job", SOURCE, 2, Map.of(0, 20L), 1, RESOURCE);
        Assertions.assertEquals(List.of(Map.of(0, 20L)), commits);
    }

    // The committer keeps the newest offsets of a few groups only, forgetting the oldest one with nothing to commit.
    @Test
    public void testTheCommitterForgetsOldGroups() {
        ConsumerGroupOffsetCommitter committer = new ConsumerGroupOffsetCommitter();
        for (int i = 0; i < ConsumerGroupOffsetCommitter.MAX_GROUPS + 2; i++) {
            ConsumerGroupOffsetCommitter.Source source = new ConsumerGroupOffsetCommitter.Source(
                    "127.0.0." + (i + 1) + ":9092", "topic1", ImmutableMap.of("group.id", "group" + i));
            committer.offer("job", source, i + 1, Map.of(0, (long) i), 1, RESOURCE);
        }
        Map<?, ?> kept = Deencapsulation.getField(committer, "groups");
        Assertions.assertEquals(ConsumerGroupOffsetCommitter.MAX_GROUPS, kept.size());
        Assertions.assertEquals(ConsumerGroupOffsetCommitter.MAX_GROUPS + 2, commits.size());
    }
}
