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

    // the commits that reached Kafka: the brokers, the group, the client and the offsets of each
    private final List<String> brokers = new CopyOnWriteArrayList<>();
    private final List<String> groups = new CopyOnWriteArrayList<>();
    private final List<String> clients = new CopyOnWriteArrayList<>();
    private final List<Map<Integer, Long>> commits = new CopyOnWriteArrayList<>();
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
                    commits.add(new HashMap<>(offsets));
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
