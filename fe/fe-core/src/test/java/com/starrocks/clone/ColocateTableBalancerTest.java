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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/test/java/org/apache/doris/clone/ColocateTableBalancerTest.java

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

package com.starrocks.clone;

import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Multimap;
import com.google.common.collect.Sets;
import com.starrocks.alter.SystemHandler;
import com.starrocks.catalog.ColocateGroupSchema;
import com.starrocks.catalog.ColocateTableIndex;
import com.starrocks.catalog.ColocateTableIndex.GroupId;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.DistributionInfo;
import com.starrocks.catalog.LocalTablet;
import com.starrocks.catalog.LocalTablet.TabletHealthStatus;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.TabletInvertedIndex;
import com.starrocks.clone.BalanceStat.BalanceType;
import com.starrocks.common.Config;
import com.starrocks.common.FeConstants;
import com.starrocks.common.Pair;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.concurrent.lock.YieldableLock;
import com.starrocks.leader.TabletCollector;
import com.starrocks.load.routineload.RoutineLoadTaskScheduler;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LocalMetastore;
import com.starrocks.system.Backend;
import com.starrocks.system.SystemInfoService;
import com.starrocks.type.IntegerType;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Delegate;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.commons.lang3.reflect.MethodUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer.MethodName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

@TestMethodOrder(MethodName.class)
public class ColocateTableBalancerTest {
    private static ColocateTableBalancer balancer = ColocateTableBalancer.getInstance();

    private Backend backend1;
    private Backend backend2;
    private Backend backend3;
    private Backend backend4;
    private Backend backend5;
    private Backend backend6;
    private Backend backend7;
    private Backend backend8;
    private Backend backend9;

    private Map<Long, Double> mixLoadScores;

    private static StarRocksAssert starRocksAssert;

    @BeforeAll
    public static void beforeClass() throws Exception {
        new MockUp<ColocateTableBalancer>() {
            @Mock
            protected void runAfterLeaseValid() {
                System.out.println("Mocked ColocateTableBalancer.runAfterLeaseValid() called");
            }
        };
        new MockUp<SystemHandler>() {
            @Mock
            protected void runAfterLeaseValid() {
                System.out.println("Mocked SystemHandler.runAfterLeaseValid() called");
            }
        };
        new MockUp<RoutineLoadTaskScheduler>() {
            @Mock
            protected void runAfterLeaseValid() {
                // the interval is 0, so skip log printing to prevent too many logs
            }
        };
        new MockUp<TabletChecker>() {
            @Mock
            protected void runAfterLeaseValid() {
                System.out.println("Mocked TabletChecker.runAfterLeaseValid() called");
            }
        };

        UtFrameUtils.createMinStarRocksCluster();
        GlobalStateMgr.getCurrentState().getAlterJobMgr().stop();
        GlobalStateMgr.getCurrentState().getHeartbeatMgr().setStop();
        GlobalStateMgr.getCurrentState().getTabletScheduler().setStop();
        TabletCollector collector = (TabletCollector) Deencapsulation.getField(GlobalStateMgr.getCurrentState(),
                "tabletCollector");
        collector.setStop();
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        starRocksAssert = new StarRocksAssert(ctx);
    }

    @BeforeEach
    public void setUp() throws Exception {
        backend1 = new Backend(1L, "192.168.1.1", 9050);
        backend2 = new Backend(2L, "192.168.1.2", 9050);
        backend3 = new Backend(3L, "192.168.1.3", 9050);
        backend4 = new Backend(4L, "192.168.1.4", 9050);
        backend5 = new Backend(5L, "192.168.1.5", 9050);
        backend6 = new Backend(6L, "192.168.1.6", 9050);
        // 7,8,9 are on same host
        backend7 = new Backend(7L, "192.168.1.8", 9050);
        backend8 = new Backend(8L, "192.168.1.8", 9050);
        backend9 = new Backend(9L, "192.168.1.8", 9050);

        mixLoadScores = Maps.newHashMap();
        mixLoadScores.put(1L, 0.1);
        mixLoadScores.put(2L, 0.5);
        mixLoadScores.put(3L, 0.4);
        mixLoadScores.put(4L, 0.2);
        mixLoadScores.put(5L, 0.3);
        mixLoadScores.put(6L, 0.6);
        mixLoadScores.put(7L, 0.8);
        mixLoadScores.put(8L, 0.7);
        mixLoadScores.put(9L, 0.9);
    }

    private ColocateTableIndex createColocateIndex(GroupId groupId, List<Long> flatList, int replicationNum) {
        ColocateTableIndex colocateTableIndex = new ColocateTableIndex();
        List<List<Long>> backendsPerBucketSeq = Lists.partition(flatList, replicationNum);
        colocateTableIndex.addBackendsPerBucketSeq(groupId, backendsPerBucketSeq);
        return colocateTableIndex;
    }

    @Test
    public void test1MatchGroup() throws Exception {
        starRocksAssert.withDatabase("db1").useDatabase("db1")
                    .withTable("CREATE TABLE db1.tbl(id INT NOT NULL) " +
                                "distributed by hash(`id`) buckets 3 " +
                                "properties('replication_num' = '1', 'colocate_with' = 'group1');");

        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        LocalMetastore metastore = globalStateMgr.getLocalMetastore();
        Database database = metastore.getDb("db1");
        OlapTable table = (OlapTable) metastore.getTable(database.getFullName(), "tbl");

        ColocateTableIndex colocateIndex = globalStateMgr.getColocateTableIndex();
        List<List<Long>> bl = Lists.newArrayList();
        // current backend of the tablets is 10001
        bl.add(Lists.newArrayList(100000000L));
        bl.add(Lists.newArrayList(100000000L));
        bl.add(Lists.newArrayList(100000000L));
        colocateIndex.addBackendsPerBucketSeq(colocateIndex.getGroup(table.getId()), Lists.newArrayList(bl));

        // test if group is unstable when all its tablets are in TabletScheduler
        long tableId = table.getId();
        Deencapsulation.invoke(balancer, "matchGroups");
        GroupId groupId = globalStateMgr.getColocateTableIndex().getGroup(tableId);
        Assertions.assertTrue(globalStateMgr.getColocateTableIndex().isGroupUnstable(groupId));

        // check balance stat
        Partition partition = table.getPartition("tbl");
        PhysicalPartition physicalPartition = partition.getDefaultPhysicalPartition();
        Assertions.assertFalse(physicalPartition.isTabletBalanced());
        MaterializedIndex index = physicalPartition.getLatestBaseIndex();
        BalanceStat balanceStat = index.getBalanceStat();
        Assertions.assertFalse(balanceStat.isBalanced());
        Assertions.assertEquals(BalanceType.COLOCATION_GROUP, balanceStat.getBalanceType());

        // clean
        colocateIndex.removeTable(table.getId(), table, false);
    }

    @Test
    public void test3RepairWithBadReplica() throws Exception {
        Config.tablet_sched_disable_colocate_overall_balance = true;
        UtFrameUtils.addMockBackend(10002);
        UtFrameUtils.addMockBackend(10003);
        UtFrameUtils.addMockBackend(10004);
        starRocksAssert.withDatabase("db3").useDatabase("db3")
                    .withTable("CREATE TABLE db3.tbl3(id INT NOT NULL) " +
                                "distributed by hash(`id`) buckets 1 " +
                                "properties('replication_num' = '1', 'colocate_with' = 'group3');");

        Database database = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("db3");
        OlapTable table =
                    (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(database.getFullName(), "tbl3");

        List<Partition> partitions = Lists.newArrayList(table.getPartitions());
        LocalTablet tablet =
                (LocalTablet) partitions.get(0).getDefaultPhysicalPartition().getLatestBaseIndex().getTablets().get(0);
        tablet.getImmutableReplicas().get(0).setBad(true);
        long oldVal = Config.tablet_sched_repair_delay_factor_second;
        try {
            Config.tablet_sched_repair_delay_factor_second = -1;
            // the created pseudo min cluster can only have backend on the same host, so we can only create table with
            // single replica, we need to open this test switch to test the behavior of bad replica balance
            ColocateTableBalancer.ignoreSingleReplicaCheck = true;
            // call twice to trigger the real balance action
            Deencapsulation.invoke(balancer, "matchGroups");
            Deencapsulation.invoke(balancer, "matchGroups");
            TabletScheduler tabletScheduler = GlobalStateMgr.getCurrentState().getTabletScheduler();
            List<List<String>> result = tabletScheduler.getPendingTabletsInfo(100);
            System.out.println(result);
            Assertions.assertEquals(result.get(0).get(0), Long.toString(tablet.getId()));
            Assertions.assertEquals(result.get(0).get(3), "COLOCATE_REDUNDANT");
        } finally {
            Config.tablet_sched_repair_delay_factor_second = oldVal;
            Config.tablet_sched_disable_colocate_overall_balance = false;
        }
    }

    @Test
    public void testRepairPrecedeBalance(@Mocked SystemInfoService infoService,
                                         @Mocked ClusterLoadStatistic statistic,
                                         @Mocked Backend myBackend1,
                                         @Mocked Backend myBackend2,
                                         @Mocked Backend myBackend3,
                                         @Mocked Backend myBackend4,
                                         @Mocked Backend myBackend5) {
        new Expectations() {
            {
                // backend1 is available
                infoService.getBackend(1L);
                result = myBackend1;
                minTimes = 0;
                myBackend1.isAvailable();
                result = true;
                minTimes = 0;
                myBackend1.getHost();
                result = "192.168.0.111";

                // backend2 is available
                infoService.getBackend(2L);
                result = myBackend2;
                minTimes = 0;
                myBackend2.isAvailable();
                result = true;
                minTimes = 0;
                myBackend2.getHost();
                result = "192.168.0.112";

                // backend3 is available
                infoService.getBackend(3L);
                result = myBackend3;
                minTimes = 0;
                myBackend3.isAvailable();
                result = true;
                minTimes = 0;
                myBackend3.getHost();
                result = "192.168.0.113";

                // backend4 is available
                infoService.getBackend(4L);
                result = myBackend4;
                minTimes = 0;
                myBackend4.isAvailable();
                result = true;
                minTimes = 0;
                myBackend4.getHost();
                result = "192.168.0.114";

                // backend5 not available, and dead for a long time
                infoService.getBackend(5L);
                result = myBackend5;
                minTimes = 0;
                myBackend5.isAvailable();
                result = false;
                minTimes = 0;
                myBackend5.isAlive();
                result = false;
                minTimes = 0;
                myBackend5.getLastUpdateMs();
                result = System.currentTimeMillis() - Config.tablet_sched_colocate_be_down_tolerate_time_s * 1000 * 2;
                minTimes = 0;
                myBackend5.getHost();
                result = "192.168.0.115";
            }
        };

        FeConstants.runningUnitTest = true;

        GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getIdToBackend();
        GroupId groupId = new GroupId(10005, 10006);
        short replicationNUm = 3;
        ColocateTableIndex colocateTableIndex = createColocateIndex(groupId,
                    Lists.newArrayList(1L, 2L, 3L, 1L, 2L, 3L, 1L, 2L, 4L, 1L, 2L, 5L), replicationNUm);
        setGroup2Schema(groupId, colocateTableIndex, 4, replicationNUm);

        Set<Long> unavailableBeIds = Sets.newHashSet(5L);
        List<List<Long>> balancedBackendsPerBucketSeq = Lists.newArrayList();
        List<Long> availBackendIds = Lists.newArrayList(1L, 2L, 3L, 4L);
        boolean changed = false;
        ColocateTableBalancer.disableRepairPrecedence = true;
        changed = (Boolean) Deencapsulation
                    .invoke(balancer, "doRelocateAndBalance", groupId, unavailableBeIds, availBackendIds,
                                colocateTableIndex, infoService, statistic, balancedBackendsPerBucketSeq);
        Assertions.assertTrue(changed);
        System.out.println(balancedBackendsPerBucketSeq);
        List<List<Long>> expected = Lists.partition(
                    Lists.newArrayList(4L, 2L, 3L, 1L, 2L, 3L, 1L, 3L, 4L, 1L, 2L, 4L), 3);
        Assertions.assertEquals(expected, balancedBackendsPerBucketSeq);

        ColocateTableBalancer.disableRepairPrecedence = false;
        balancedBackendsPerBucketSeq.clear();
        changed = (Boolean) Deencapsulation
                    .invoke(balancer, "doRelocateAndBalance", groupId, unavailableBeIds, availBackendIds,
                                colocateTableIndex, infoService, statistic, balancedBackendsPerBucketSeq);
        Assertions.assertTrue(changed);
        System.out.println(balancedBackendsPerBucketSeq);
        expected = Lists.partition(
                    Lists.newArrayList(1L, 2L, 3L, 1L, 2L, 3L, 1L, 2L, 4L, 1L, 2L, 4L), 3);
        Assertions.assertEquals(expected, balancedBackendsPerBucketSeq);
    }

    @Test
    public void testPerGroupBalance(@Mocked SystemInfoService infoService,
                                    @Mocked ClusterLoadStatistic statistic) throws InterruptedException {
        new Expectations() {
            {
                // try to fix the unstable test
                // java.util.ConcurrentModificationException
                //    at mockit.internal.expectations.state.ExecutingTest.isInjectableMock(ExecutingTest.java:142)
                //    at mockit.internal.expectations.state.ExecutingTest.addInjectableMock(ExecutingTest.java:137)
                //    at com.starrocks.clone.ColocateTableBalancerTest$2.<init>(ColocateTableBalancerTest.java:342)
                //    at com.starrocks.clone.ColocateTableBalancerTest.testPerGroupBalance(ColocateTableBalancerTest.java:340)
                //
                // this exception happens at the internal of the mockit, probably a bug of mockit
                // need to use concurrent safe list for mockit.internal.expectations.state.ExecutingTest#injectableMocks
                // because mockit itself will start some background thread to clean `injectableMocks` which will have
                // conflict with our test thread, here is just a workaround, wait for a while to avoid that.
                Thread.sleep(2000);
                infoService.getBackend(1L);
                result = backend1;
                minTimes = 0;
                infoService.getBackend(2L);
                result = backend2;
                minTimes = 0;
                infoService.getBackend(3L);
                result = backend3;
                minTimes = 0;
                infoService.getBackend(4L);
                result = backend4;
                minTimes = 0;
                infoService.getBackend(5L);
                result = backend5;
                minTimes = 0;
                infoService.getBackend(6L);
                result = backend6;
                minTimes = 0;
                infoService.getBackend(7L);
                result = backend7;
                minTimes = 0;
                infoService.getBackend(8L);
                result = backend8;
                minTimes = 0;
                infoService.getBackend(9L);
                result = backend9;
                minTimes = 0;

                statistic.getBackendLoadStatistic(anyLong);
                result = null;
                minTimes = 0;
            }
        };

        GroupId groupId = new GroupId(10000, 10001);
        List<Column> distributionCols = Lists.newArrayList();
        distributionCols.add(new Column("k1", IntegerType.INT));
        ColocateGroupSchema groupSchema = new ColocateGroupSchema(groupId, distributionCols, 5,
                (short) 3, DistributionInfo.DistributionInfoType.HASH);
        Map<GroupId, ColocateGroupSchema> group2Schema = Maps.newHashMap();
        group2Schema.put(groupId, groupSchema);

        // 1. balance an imbalanced group
        // [[1, 2, 3], [4, 1, 2], [3, 4, 1], [2, 3, 4], [1, 2, 3]]
        FeConstants.runningUnitTest = true;
        ColocateTableIndex colocateTableIndex = createColocateIndex(groupId,
                    Lists.newArrayList(1L, 2L, 3L, 4L, 1L, 2L, 3L, 4L, 1L, 2L, 3L, 4L, 1L, 2L, 3L), 3);
        Deencapsulation.setField(colocateTableIndex, "group2Schema", group2Schema);

        List<List<Long>> balancedBackendsPerBucketSeq = Lists.newArrayList();
        List<Long> allAvailBackendIds = Lists.newArrayList(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L);
        boolean changed = (Boolean) Deencapsulation
                    .invoke(balancer, "doRelocateAndBalance", groupId, new HashSet<Long>(), allAvailBackendIds,
                                colocateTableIndex, infoService, statistic, balancedBackendsPerBucketSeq);
        List<List<Long>> expected = Lists.partition(
                    Lists.newArrayList(9L, 5L, 3L, 4L, 6L, 8L, 7L, 6L, 1L, 2L, 9L, 4L, 1L, 2L, 3L), 3);
        Assertions.assertTrue(changed);
        Assertions.assertEquals(expected, balancedBackendsPerBucketSeq);

        // 2. balance an already balanced group
        colocateTableIndex = createColocateIndex(groupId,
                    Lists.newArrayList(9L, 8L, 7L, 8L, 6L, 5L, 9L, 4L, 1L, 2L, 3L, 4L, 1L, 2L, 3L), 3);
        Deencapsulation.setField(colocateTableIndex, "group2Schema", group2Schema);
        balancedBackendsPerBucketSeq.clear();
        changed = (Boolean) Deencapsulation
                    .invoke(balancer, "doRelocateAndBalance", groupId, new HashSet<Long>(), allAvailBackendIds,
                                colocateTableIndex, infoService, statistic, balancedBackendsPerBucketSeq);
        System.out.println(balancedBackendsPerBucketSeq);
        Assertions.assertFalse(changed);
        Assertions.assertTrue(balancedBackendsPerBucketSeq.isEmpty());

        try {
            Thread.sleep(1000L);
        } catch (Exception e) {
            e.printStackTrace();
        }

        GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getIdToBackend();

        GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackendIds();
    }

    @Test
    public void testOverallGroupBalance(@Mocked SystemInfoService infoService,
                                        @Mocked ClusterLoadStatistic statistic) throws InterruptedException {
        new Expectations() {
            {
                infoService.getBackend(1L);
                result = backend1;
                minTimes = 0;
                infoService.getBackend(2L);
                result = backend2;
                minTimes = 0;
                infoService.getBackend(3L);
                result = backend3;
                minTimes = 0;
                infoService.getBackend(4L);
                result = backend4;
                minTimes = 0;
                infoService.getBackend(5L);
                result = backend5;
                minTimes = 0;

                statistic.getBackendLoadStatistic(anyLong);
                result = null;
                minTimes = 0;

                infoService.getAvailableBackendIds();
                result = Lists.newArrayList(1L, 2L, 3L, 4L, 5L);
                minTimes = 0;

                infoService.getBackendHostById(1L);
                result = backend1.getHost();
                minTimes = 0;

                infoService.getBackendHostById(2L);
                result = backend2.getHost();
                minTimes = 0;

                infoService.getBackendHostById(3L);
                result = backend3.getHost();
                minTimes = 0;

                infoService.getBackendHostById(4L);
                result = backend4.getHost();
                minTimes = 0;

                infoService.getBackendHostById(5L);
                result = backend5.getHost();
                minTimes = 0;
            }
        };

        new MockUp<ColocateTableIndex>() {
            @Mock
            public int getNumOfTabletsPerBucket(GroupId groupId) {
                return 1;
            }
        };

        new MockUp<TabletScheduler>() {
            @Mock
            public synchronized Map<GroupId, Long> getTabletsNumInScheduleForEachCG() {
                return Maps.newHashMap();
            }
        };

        GroupId groupId1 = new GroupId(10000, 10001);
        GroupId groupId2 = new GroupId(10010, 10011);
        // init group1
        List<GroupId> groupIds = Arrays.asList(groupId1, groupId2);
        Map<GroupId, ColocateGroupSchema> group2Schema = Maps.newHashMap();
        for (GroupId groupId : groupIds) {
            List<Column> distributionCols = Lists.newArrayList();
            distributionCols.add(new Column("k1", IntegerType.INT));
            ColocateGroupSchema groupSchema = new ColocateGroupSchema(groupId, distributionCols, 3,
                    (short) 1, DistributionInfo.DistributionInfoType.HASH);
            group2Schema.put(groupId, groupSchema);
        }
        ColocateTableIndex colocateTableIndex = GlobalStateMgr.getCurrentState().getColocateTableIndex();
        // For group 1, bucket: 3, replication_num: 1, backend list per bucket seq: [[1], [2], [3]]
        colocateTableIndex.addBackendsPerBucketSeq(groupId1,
                    Lists.partition(Lists.newArrayList(1L, 2L, 3L), 1));
        // For group 2, bucket: 3, replication_num: 1, backend list per bucket seq: [[1], [2], [3]]
        colocateTableIndex.addBackendsPerBucketSeq(groupId2,
                    Lists.partition(Lists.newArrayList(1L, 2L, 3L), 1));
        Deencapsulation.setField(colocateTableIndex, "group2Schema", group2Schema);
        Multimap<GroupId, Long> group2Tables = ArrayListMultimap.create();
        group2Tables.put(groupId1, 20001L);
        group2Tables.put(groupId2, 20002L);
        Deencapsulation.setField(colocateTableIndex, "group2Tables", group2Tables);

        // replicas of group 1 and group 2 only distribute on backends 1, 2, 3, and each backend of these backends
        // has one replica of the two groups, so from every group's view, it's already balanced, but from overview,
        // backend 4 and 5 has zero replica distributed, here we test overall balance process works
        List<Long> availableBackends = infoService.getAvailableBackendIds();
        System.out.println(availableBackends);
        Deencapsulation.invoke(balancer, "relocateAndBalanceAllGroups");
        List<List<Long>> list1 = colocateTableIndex.getBackendsPerBucketSeq(groupId1);
        List<List<Long>> list2 = colocateTableIndex.getBackendsPerBucketSeq(groupId2);
        System.out.println(list1);
        System.out.println(list2);
        // TODO: find the reason why the mock record doesn't take effect
        if (!availableBackends.isEmpty()) {
            // backend id -> count
            Map<Long, Integer> result = Maps.newHashMap();
            list1.forEach(e -> result.merge(e.get(0), 1, Integer::sum));
            list2.forEach(e -> result.merge(e.get(0), 1, Integer::sum));
            System.out.println(result);
            // totally 6 replicas, after adding 2 backends and overall balance,
            // every backend should have 1 replica, except one
            Assertions.assertEquals(Lists.newArrayList(1, 1, 1, 1, 2),
                        result.values().stream().sorted().collect(Collectors.toList()));
        }
    }

    private void setGroup2Schema(GroupId groupId, ColocateTableIndex colocateTableIndex,
                                 int bucketNum, short replicationNum) {
        List<Column> distributionCols = Lists.newArrayList();
        distributionCols.add(new Column("k1", IntegerType.INT));
        ColocateGroupSchema groupSchema =
                    new ColocateGroupSchema(groupId, distributionCols, bucketNum, replicationNum,
                            DistributionInfo.DistributionInfoType.HASH);
        Map<GroupId, ColocateGroupSchema> group2Schema = Maps.newHashMap();
        group2Schema.put(groupId, groupSchema);
        Deencapsulation.setField(colocateTableIndex, "group2Schema", group2Schema);
    }

    @Test
    public void testBalanceWithOnlyOneAvailableBackend(@Mocked SystemInfoService infoService,
                                                       @Mocked ClusterLoadStatistic statistic,
                                                       @Mocked Backend myBackend2,
                                                       @Mocked Backend myBackend3,
                                                       @Mocked Backend myBackend4) {
        new Expectations() {
            {
                // backend2 is available
                infoService.getBackend(2L);
                result = myBackend2;
                minTimes = 0;
                myBackend2.isAvailable();
                result = true;
                minTimes = 0;

                // backend3 not available, and dead for a long time
                infoService.getBackend(3L);
                result = myBackend3;
                minTimes = 0;
                myBackend3.isAvailable();
                result = false;
                minTimes = 0;
                myBackend3.isAlive();
                result = false;
                minTimes = 0;
                myBackend3.getLastUpdateMs();
                result = System.currentTimeMillis() - Config.tablet_sched_colocate_be_down_tolerate_time_s * 1000 * 2;
                minTimes = 0;

                // backend4 not available, and dead for a short time
                infoService.getBackend(4L);
                result = myBackend4;
                minTimes = 0;
                myBackend4.isAvailable();
                result = false;
                minTimes = 0;
                myBackend4.isAlive();
                result = false;
                minTimes = 0;
                myBackend4.getLastUpdateMs();
                result = System.currentTimeMillis();
                minTimes = 0;
            }
        };

        // To avoid "missing x invocation to..." error
        GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getIdToBackend();
        GroupId groupId = new GroupId(10000, 10001);
        ColocateTableIndex colocateTableIndex = createColocateIndex(groupId,
                    Lists.newArrayList(4L, 2L, 3L, 4L, 2L, 3L, 4L, 2L, 3L), 3);
        setGroup2Schema(groupId, colocateTableIndex, 3, (short) 3);

        Set<Long> unavailableBeIds = Sets.newHashSet(3L, 4L);
        List<List<Long>> balancedBackendsPerBucketSeq = Lists.newArrayList();
        List<Long> availBackendIds = Lists.newArrayList(2L);

        boolean changed = (Boolean) Deencapsulation
                    .invoke(balancer, "doRelocateAndBalance", groupId, unavailableBeIds, availBackendIds,
                                colocateTableIndex, infoService, statistic, balancedBackendsPerBucketSeq);
        // in this case, there is only on available backend, no need to make balancing decision.
        Assertions.assertFalse(changed);
    }

    @Test
    public void testBalanceWithSingleReplica(@Mocked SystemInfoService infoService,
                                             @Mocked ClusterLoadStatistic statistic,
                                             @Mocked Backend myBackend2,
                                             @Mocked Backend myBackend3,
                                             @Mocked Backend myBackend4) {
        new Expectations() {
            {
                // backend2 is available
                infoService.getBackend(2L);
                result = myBackend2;
                minTimes = 0;
                myBackend2.isAvailable();
                result = true;
                minTimes = 0;
                myBackend2.getHost();
                result = "192.168.0.112";
                minTimes = 0;

                // backend3 is available
                infoService.getBackend(3L);
                result = myBackend3;
                minTimes = 0;
                myBackend3.isAvailable();
                result = true;
                minTimes = 0;
                myBackend3.getHost();
                result = "192.168.0.113";
                minTimes = 0;

                // backend4 not available, and dead for a short time
                infoService.getBackend(4L);
                result = myBackend4;
                minTimes = 0;
                myBackend4.isAvailable();
                result = false;
                minTimes = 0;
                myBackend4.isAlive();
                result = true;
                minTimes = 0;
                myBackend4.getLastUpdateMs();
                result = System.currentTimeMillis();
                minTimes = 0;
                myBackend4.getHost();
                result = "192.168.0.114";
                minTimes = 0;
            }
        };

        GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getIdToBackend();
        GroupId groupId = new GroupId(10000, 10001);
        ColocateTableIndex colocateTableIndex = createColocateIndex(groupId,
                    Lists.newArrayList(4L, 2L, 3L, 4L, 2L, 3L, 4L, 2L, 3L), 1);
        setGroup2Schema(groupId, colocateTableIndex, 9, (short) 1);

        Set<Long> unavailableBeIds = Sets.newHashSet(4L);
        List<List<Long>> balancedBackendsPerBucketSeq = Lists.newArrayList();
        List<Long> availBackendIds = Lists.newArrayList(2L, 3L);
        boolean changed = false;

        changed = (Boolean) Deencapsulation
                    .invoke(balancer, "doRelocateAndBalance", groupId, unavailableBeIds, availBackendIds,
                                colocateTableIndex, infoService, statistic, balancedBackendsPerBucketSeq);
        // there is unavailable backend, but the replication number is 1 and replicas on available backends are
        // already balanced, so the bucket sequence will remain unchanged.
        Assertions.assertFalse(changed);

        colocateTableIndex = createColocateIndex(groupId,
                    Lists.newArrayList(2L, 2L, 4L, 2L, 2L, 4L, 3L, 2L, 4L), 1);
        setGroup2Schema(groupId, colocateTableIndex, 9, (short) 1);
        changed = (Boolean) Deencapsulation
                    .invoke(balancer, "doRelocateAndBalance", groupId, unavailableBeIds, availBackendIds,
                                colocateTableIndex, infoService, statistic, balancedBackendsPerBucketSeq);
        Assertions.assertTrue(changed);
        System.out.println(balancedBackendsPerBucketSeq);
        List<List<Long>> expected = Lists.partition(
                    Lists.newArrayList(3L, 3L, 4L, 2L, 2L, 4L, 3L, 2L, 4L), 1);
        // there is unavailable backend, but the replication number is 1 and replicas on available backends are
        // not balanced, check the balancer actually working.
        Assertions.assertEquals(expected, balancedBackendsPerBucketSeq);

        new Expectations() {
            {
                myBackend4.isDecommissioned();
                result = true;
                minTimes = 0;
            }
        };
        balancedBackendsPerBucketSeq = Lists.newArrayList();
        colocateTableIndex = createColocateIndex(groupId,
                    Lists.newArrayList(2L, 2L, 4L, 2L, 2L, 4L, 3L, 2L, 4L), 1);
        setGroup2Schema(groupId, colocateTableIndex, 9, (short) 1);
        changed = (Boolean) Deencapsulation
                    .invoke(balancer, "doRelocateAndBalance", groupId, unavailableBeIds, availBackendIds,
                                colocateTableIndex, infoService, statistic, balancedBackendsPerBucketSeq);
        Assertions.assertTrue(changed);
        System.out.println(balancedBackendsPerBucketSeq);
        List<List<Long>> expected3 = Lists.partition(
                    Lists.newArrayList(2L, 2L, 3L, 2L, 2L, 3L, 3L, 2L, 3L), 1);
        // there is unavailable backend, but the replication number is 1 and there is decommissioned backend,
        // so we need to do relocation first.
        Assertions.assertEquals(expected3, balancedBackendsPerBucketSeq);
    }

    @Test
    public void testFixBalanceEndlessLoop(@Mocked SystemInfoService infoService,
                                          @Mocked ClusterLoadStatistic statistic) {
        new Expectations() {
            {
                infoService.getBackend(1L);
                result = backend1;
                minTimes = 0;
                infoService.getBackend(2L);
                result = backend2;
                minTimes = 0;
                infoService.getBackend(3L);
                result = backend3;
                minTimes = 0;
                infoService.getBackend(4L);
                result = backend4;
                minTimes = 0;
                infoService.getBackend(5L);
                result = backend5;
                minTimes = 0;
                infoService.getBackend(6L);
                result = backend6;
                minTimes = 0;
                infoService.getBackend(7L);
                result = backend7;
                minTimes = 0;
                infoService.getBackend(8L);
                result = backend8;
                minTimes = 0;
                infoService.getBackend(9L);
                result = backend9;
                minTimes = 0;
                statistic.getBackendLoadStatistic(anyLong);
                result = null;
                minTimes = 0;
            }
        };
        GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getIdToBackend();
        GroupId groupId = new GroupId(10000, 10001);
        List<Column> distributionCols = Lists.newArrayList();
        distributionCols.add(new Column("k1", IntegerType.INT));
        ColocateGroupSchema groupSchema = new ColocateGroupSchema(groupId, distributionCols, 5,
                (short) 1, DistributionInfo.DistributionInfoType.HASH);
        Map<GroupId, ColocateGroupSchema> group2Schema = Maps.newHashMap();
        group2Schema.put(groupId, groupSchema);

        // 1. only one available backend
        // [[7], [7], [7], [7], [7]]
        ColocateTableIndex colocateTableIndex = createColocateIndex(groupId,
                    Lists.newArrayList(7L, 7L, 7L, 7L, 7L), 3);
        Deencapsulation.setField(colocateTableIndex, "group2Schema", group2Schema);

        List<List<Long>> balancedBackendsPerBucketSeq = Lists.newArrayList();
        List<Long> allAvailBackendIds = Lists.newArrayList(7L);
        boolean changed =
                    Deencapsulation.invoke(balancer, "doRelocateAndBalance",
                                groupId, new HashSet<Long>(), allAvailBackendIds,
                                colocateTableIndex, infoService, statistic, balancedBackendsPerBucketSeq);
        Assertions.assertFalse(changed);

        // 2. all backends are checked but this round is not changed
        // [[7], [7], [7], [7], [7]]
        // and add new backends 8, 9 that are on the same host with 7
        colocateTableIndex = createColocateIndex(groupId,
                    Lists.newArrayList(7L, 7L, 7L, 7L, 7L), 3);
        Deencapsulation.setField(colocateTableIndex, "group2Schema", group2Schema);

        balancedBackendsPerBucketSeq = Lists.newArrayList();
        allAvailBackendIds = Lists.newArrayList(7L, 8L, 9L);
        changed =
                    Deencapsulation.invoke(balancer, "doRelocateAndBalance",
                                groupId, new HashSet<Long>(), allAvailBackendIds,
                                colocateTableIndex, infoService, statistic, balancedBackendsPerBucketSeq);
        Assertions.assertFalse(changed);

        // 3. all backends are not available
        colocateTableIndex = createColocateIndex(groupId,
                    Lists.newArrayList(7L, 7L, 7L, 7L, 7L), 3);
        Deencapsulation.setField(colocateTableIndex, "group2Schema", group2Schema);
        balancedBackendsPerBucketSeq = Lists.newArrayList();
        allAvailBackendIds = Lists.newArrayList();
        Set<Long> unAvailableBackendIds = Sets.newHashSet(7L);
        changed = Deencapsulation
                    .invoke(balancer, "doRelocateAndBalance", groupId, unAvailableBackendIds, allAvailBackendIds,
                                colocateTableIndex, infoService, statistic, balancedBackendsPerBucketSeq);
        Assertions.assertFalse(changed);
    }

    @Test
    public void testGetSortedBackendReplicaNumPairs(@Mocked ClusterLoadStatistic statistic) {
        new Expectations() {
            {
                statistic.getBackendLoadStatistic(anyLong);
                result = new Delegate<BackendLoadStatistic>() {
                    BackendLoadStatistic delegate(Long beId) {
                        return new FakeBackendLoadStatistic(beId, null, null, null);
                    }
                };
                minTimes = 0;
            }
        };

        GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getIdToBackend();
        // all buckets are on different be
        List<Long> allAvailBackendIds = Lists.newArrayList(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L);
        Set<Long> unavailBackendIds = Sets.newHashSet(9L);
        List<Long> flatBackendsPerBucketSeq = Lists.newArrayList(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L);
        List<Map.Entry<Long, Long>> backends = Deencapsulation.invoke(balancer, "getSortedBackendReplicaNumPairs",
                    allAvailBackendIds, unavailBackendIds, statistic, flatBackendsPerBucketSeq);
        long[] backendIds = backends.stream().mapToLong(Map.Entry::getKey).toArray();
        Assertions.assertArrayEquals(new long[] {7L, 8L, 6L, 2L, 3L, 5L, 4L, 1L}, backendIds);

        // 0,1 bucket on same be and 5, 6 on same be
        flatBackendsPerBucketSeq = Lists.newArrayList(1L, 1L, 3L, 4L, 5L, 6L, 7L, 7L, 9L);
        backends = Deencapsulation
                    .invoke(balancer, "getSortedBackendReplicaNumPairs", allAvailBackendIds, unavailBackendIds,
                                statistic, flatBackendsPerBucketSeq);
        backendIds = backends.stream().mapToLong(Map.Entry::getKey).toArray();
        Assertions.assertArrayEquals(new long[] {7L, 1L, 6L, 3L, 5L, 4L, 8L, 2L}, backendIds);
    }

    public final class FakeBackendLoadStatistic extends BackendLoadStatistic {
        public FakeBackendLoadStatistic(long beId, String clusterName, SystemInfoService infoService,
                                        TabletInvertedIndex invertedIndex) {
            super(beId, clusterName, infoService, invertedIndex);
        }

        @Override
        public double getMixLoadScore() {
            return mixLoadScores.get(getBeId());
        }
    }

    @Test
    public void testGetBeSeqIndexes() {
        List<Long> flatBackendsPerBucketSeq = Lists.newArrayList(1L, 2L, 2L, 3L, 4L, 2L);
        List<Integer> indexes = Deencapsulation.invoke(balancer,
                    "getBeSeqIndexes", flatBackendsPerBucketSeq, 2L);
        Assertions.assertArrayEquals(new int[] {1, 2, 5}, indexes.stream().mapToInt(i -> i).toArray());
        System.out.println("backend1 id is " + backend1.getId());
    }

    @Test
    public void testGetUnavailableBeIdsInGroup() {
        GroupId groupId = new GroupId(10000, 10001);
        List<Long> allBackendsInGroup = Lists.newArrayList(1L, 2L, 3L, 4L, 5L);
        List<List<Long>> backendsPerBucketSeq = new ArrayList<>();
        backendsPerBucketSeq.add(allBackendsInGroup);
        ColocateTableIndex colocateTableIndex = new ColocateTableIndex();
        SystemInfoService infoService = new SystemInfoService();
        colocateTableIndex.addBackendsPerBucketSeq(groupId, backendsPerBucketSeq);

        Backend be2 = new Backend(2L, "", 2002);
        be2.setAlive(true);
        infoService.replayAddBackend(be2);

        Backend be3 = new Backend(3L, "", 3003);
        be3.setAlive(false);
        be3.setLastUpdateMs(System.currentTimeMillis() - Config.tablet_sched_colocate_be_down_tolerate_time_s * 1000 * 2);
        infoService.replayAddBackend(be3);

        Backend be4 = new Backend(4L, "", 4004);
        be4.setAlive(false);
        be4.setLastUpdateMs(System.currentTimeMillis());
        infoService.replayAddBackend(be4);

        Backend be5 = new Backend(5L, "", 5005);
        be5.setDecommissioned(true);
        infoService.replayAddBackend(be5);

        GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getIdToBackend();

        Set<Long> unavailableBeIds = Deencapsulation
                    .invoke(balancer, "getUnavailableBeIdsInGroup", infoService, colocateTableIndex, groupId);
        Assertions.assertArrayEquals(new long[] {1L, 3L, 5L},
                    unavailableBeIds.stream().mapToLong(i -> i).sorted().toArray());
    }

    @Test
    public void testGetAvailableBeIds(@Mocked SystemInfoService infoService,
                                      @Mocked Backend myBackend2,
                                      @Mocked Backend myBackend3,
                                      @Mocked Backend myBackend4,
                                      @Mocked Backend myBackend5) {
        List<Long> clusterBackendIds = Lists.newArrayList(1L, 2L, 3L, 4L, 5L);
        new Expectations() {
            {
                infoService.getBackendIds(false);
                result = clusterBackendIds;
                minTimes = 0;

                infoService.getBackend(1L);
                result = null;
                minTimes = 0;

                // backend2 is available
                infoService.getBackend(2L);
                result = myBackend2;
                minTimes = 0;
                myBackend2.isAvailable();
                result = true;
                minTimes = 0;

                // backend3 not available, and dead for a long time
                infoService.getBackend(3L);
                result = myBackend3;
                minTimes = 0;
                myBackend3.isAvailable();
                result = false;
                minTimes = 0;
                myBackend3.isAlive();
                result = false;
                minTimes = 0;
                myBackend3.getLastUpdateMs();
                result = System.currentTimeMillis() - Config.tablet_sched_colocate_be_down_tolerate_time_s * 1000 * 2;
                minTimes = 0;

                // backend4 available, not alive but dead for a short time
                infoService.getBackend(4L);
                result = myBackend4;
                minTimes = 0;
                myBackend4.isAvailable();
                result = false;
                minTimes = 0;
                myBackend4.isAlive();
                result = false;
                minTimes = 0;
                myBackend4.getLastUpdateMs();
                result = System.currentTimeMillis();
                minTimes = 0;

                // backend5 not available, and in decommission
                infoService.getBackend(5L);
                result = myBackend5;
                minTimes = 0;
                myBackend5.isAvailable();
                result = false;
                minTimes = 0;
                myBackend5.isAlive();
                result = true;
                minTimes = 0;
                myBackend5.isDecommissioned();
                result = true;
                minTimes = 0;
            }
        };

        GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getIdToBackend();
        List<Long> availableBeIds = Deencapsulation.invoke(balancer, "getAvailableBeIds", infoService);
        Assertions.assertArrayEquals(new long[] {2L, 4L}, availableBeIds.stream().mapToLong(i -> i).sorted().toArray());
    }

    @Test
    public void testDropBackend(@Mocked SystemInfoService infoService, @Mocked ClusterLoadStatistic statistic) {
        new Expectations() {
            {
                infoService.getBackend(1L);
                result = backend1;
                minTimes = 0;
                infoService.getBackend(2L);
                result = backend2;
                minTimes = 0;
                infoService.getBackend(3L);
                result = backend3;
                minTimes = 0;
                infoService.getBackend(4L);
                result = backend4;
                minTimes = 0;
                infoService.getBackend(5L);
                result = backend5;
                minTimes = 0;
                infoService.getBackend(6L);
                result = backend6;
                minTimes = 0;
                infoService.getBackend(7L);
                result = backend7;
                minTimes = 0;
                infoService.getBackend(8L);
                result = backend8;
                minTimes = 0;
                // backend is dropped
                infoService.getBackend(9L);
                result = null;
                minTimes = 0;

                statistic.getBackendLoadStatistic(anyLong);
                result = new Delegate<BackendLoadStatistic>() {
                    BackendLoadStatistic delegate(Long beId) {
                        return new FakeBackendLoadStatistic(beId, null, null, null);
                    }
                };
                minTimes = 0;
            }
        };
        GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getIdToBackend();
        GroupId groupId = new GroupId(10000, 10001);
        List<Column> distributionCols = Lists.newArrayList();
        distributionCols.add(new Column("k1", IntegerType.INT));
        ColocateGroupSchema groupSchema = new ColocateGroupSchema(groupId, distributionCols, 5,
                (short) 3, DistributionInfo.DistributionInfoType.HASH);
        Map<GroupId, ColocateGroupSchema> group2Schema = Maps.newHashMap();
        group2Schema.put(groupId, groupSchema);

        // group is balanced before backend 9 is dropped
        ColocateTableIndex colocateTableIndex = createColocateIndex(groupId,
                    Lists.newArrayList(9L, 8L, 7L, 8L, 6L, 5L, 9L, 4L, 1L, 2L, 3L, 4L, 1L, 2L, 3L), 3);
        Deencapsulation.setField(colocateTableIndex, "group2Schema", group2Schema);
        List<List<Long>> balancedBackendsPerBucketSeq = Lists.newArrayList();
        Set<Long> unavailableBeIds = Sets.newHashSet(9L);
        List<Long> allAvailBackendIds = Lists.newArrayList(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L);
        boolean changed = (Boolean) Deencapsulation
                    .invoke(balancer, "doRelocateAndBalance", groupId, unavailableBeIds, allAvailBackendIds,
                                colocateTableIndex, infoService, statistic, balancedBackendsPerBucketSeq);
        System.out.println(balancedBackendsPerBucketSeq);
        Assertions.assertTrue(changed);
        List<List<Long>> expected = Lists.partition(
                    Lists.newArrayList(5L, 8L, 7L, 8L, 6L, 5L, 6L, 4L, 1L, 2L, 3L, 4L, 1L, 2L, 3L), 3);
        Assertions.assertEquals(expected, balancedBackendsPerBucketSeq);
    }

    @Test
    public void testSystemStable() throws Exception {
        ColocateTableBalancer balancer = ColocateTableBalancer.getInstance();
        Backend backend1 = new Backend(100001L, "192.168.0.1", 9050);
        backend1.setAlive(true);
        Backend backend2 = new Backend(100002L, "192.168.0.2", 9050);
        backend2.setAlive(true);
        SystemInfoService infoService = new SystemInfoService();
        infoService.replayAddBackend(backend1);
        infoService.replayAddBackend(backend2);

        Assertions.assertFalse(balancer.isSystemStable(infoService));
        Assertions.assertFalse(balancer.isSystemStable(infoService));
        // set stable last time to 1s, and sleep 1s, the system becomes to stable
        Config.tablet_sched_colocate_balance_wait_system_stable_time_s = 1;
        System.out.println("before sleep, time: " + System.currentTimeMillis()
                    + "alive backend is: " + infoService.getBackendIds(true));
        Thread.sleep(2000L);
        System.out.println("after sleep, time: " + System.currentTimeMillis()
                    + "alive backend is: " + infoService.getBackendIds(true));
        Assertions.assertTrue(balancer.isSystemStable(infoService));
        Assertions.assertTrue(balancer.isSystemStable(infoService));

        // one backend is changed to not alive, the system becomes to unstable
        backend1.setAlive(false);
        Assertions.assertFalse(balancer.isSystemStable(infoService));
        Assertions.assertFalse(balancer.isSystemStable(infoService));
        System.out.println("before sleep, time: " + System.currentTimeMillis()
                    + "alive backend is: " + infoService.getBackendIds(true));
        Thread.sleep(2000L);
        System.out.println("after sleep, time: " + System.currentTimeMillis()
                    + "alive backend is: " + infoService.getBackendIds(true));
        Assertions.assertTrue(balancer.isSystemStable(infoService));
    }

    @Test
    public void testOnStoppedResetsStabilityWatermarks() throws Exception {
        // aliveBackendIds and systemStableStartTime are leader-session watermarks used to gate
        // colocate balancing on cluster stability. After demotion the next leader must
        // re-observe BE liveness and re-time the stability window from scratch.
        ColocateTableBalancer balancer = ColocateTableBalancer.getInstance();

        FieldUtils.writeField(balancer, "aliveBackendIds",
                new HashSet<>(Arrays.asList(7L, 8L)), true);
        FieldUtils.writeField(balancer, "systemStableStartTime", 123456789L, true);

        MethodUtils.invokeMethod(balancer, true, "onStopped");

        @SuppressWarnings("unchecked")
        Set<Long> aliveBackendIds = (Set<Long>) FieldUtils.readField(balancer, "aliveBackendIds", true);
        long systemStableStartTime = (long) FieldUtils.readField(balancer, "systemStableStartTime", true);
        Assertions.assertTrue(aliveBackendIds.isEmpty(), "aliveBackendIds must be reset on demotion");
        Assertions.assertEquals(-1L, systemStableStartTime, "systemStableStartTime must be reset on demotion");
    }

    @Test
    public void testInitDistInfoPerBackendMapCallsGetNumOfTabletsPerBucketOncePerGroup(
            @Mocked SystemInfoService infoService) {
        java.util.concurrent.atomic.AtomicInteger callCount = new java.util.concurrent.atomic.AtomicInteger(0);
        new MockUp<ColocateTableIndex>() {
            @Mock
            public int getNumOfTabletsPerBucket(GroupId groupId) {
                callCount.incrementAndGet();
                return 5;
            }
        };
        new Expectations() {
            {
                infoService.getAvailableBackendIds();
                result = Lists.newArrayList(1L, 2L, 3L);
                minTimes = 0;
            }
        };

        GroupId groupId1 = new GroupId(10000L, 10001L);
        GroupId coGroupId2 = new GroupId(20000L, 10001L);
        ColocateTableIndex colocateIndex = new ColocateTableIndex();
        // 4 buckets x 3 replicas = 12 bucket-replica iterations
        List<List<Long>> bucketsSeq = Lists.newArrayList(
                Lists.newArrayList(1L, 2L, 3L),
                Lists.newArrayList(1L, 2L, 3L),
                Lists.newArrayList(1L, 2L, 3L),
                Lists.newArrayList(1L, 2L, 3L));
        colocateIndex.addBackendsPerBucketSeq(groupId1, bucketsSeq);

        Map<GroupId, List<GroupId>> groupToCoGroups = Maps.newHashMap();
        groupToCoGroups.put(groupId1, Lists.newArrayList(coGroupId2));

        Deencapsulation.invoke(balancer, "initDistInfoPerBackendMap",
                colocateIndex, infoService, groupToCoGroups);

        // Must be called exactly once for groupId1 and once for coGroupId2 (2 total, not 12 * 2 = 24)
        Assertions.assertEquals(2, callCount.get());
    }

    @Test
    public void testRelocateAndBalancePerGroupMarksCrossDbColocatedGroupsUnstable() throws Exception {
        starRocksAssert.withDatabase("db_cross1").useDatabase("db_cross1")
                .withTable("CREATE TABLE db_cross1.t1(id INT NOT NULL) " +
                        "distributed by hash(`id`) buckets 3 " +
                        "properties('replication_num' = '1', 'colocate_with' = 'global_grp');");
        starRocksAssert.withDatabase("db_cross2").useDatabase("db_cross2")
                .withTable("CREATE TABLE db_cross2.t2(id INT NOT NULL) " +
                        "distributed by hash(`id`) buckets 3 " +
                        "properties('replication_num' = '1', 'colocate_with' = 'global_grp');");

        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        Database db1 = globalStateMgr.getLocalMetastore().getDb("db_cross1");
        Database db2 = globalStateMgr.getLocalMetastore().getDb("db_cross2");
        OlapTable t1 = (OlapTable) globalStateMgr.getLocalMetastore().getTable(db1.getFullName(), "t1");
        OlapTable t2 = (OlapTable) globalStateMgr.getLocalMetastore().getTable(db2.getFullName(), "t2");

        ColocateTableIndex colocateIndex = globalStateMgr.getCurrentState().getColocateTableIndex();
        GroupId gid1 = colocateIndex.getGroup(t1.getId());
        GroupId gid2 = colocateIndex.getGroup(t2.getId());
        Assertions.assertEquals(gid1.grpId, gid2.grpId);
        Assertions.assertNotEquals(gid1.dbId, gid2.dbId);

        colocateIndex.markGroupStable(gid1, false);
        colocateIndex.markGroupStable(gid2, false);
        Assertions.assertFalse(colocateIndex.isGroupUnstable(gid1));
        Assertions.assertFalse(colocateIndex.isGroupUnstable(gid2));

        SystemInfoService clusterInfo = globalStateMgr.getNodeMgr().getClusterInfo();
        long aliveBeId = clusterInfo.getBackendIds(true).get(0);
        List<List<Long>> initialSeq = Lists.newArrayList(
                Lists.newArrayList(aliveBeId),
                Lists.newArrayList(aliveBeId),
                Lists.newArrayList(aliveBeId));
        colocateIndex.addBackendsPerBucketSeq(gid1, initialSeq);
        colocateIndex.addBackendsPerBucketSeq(gid2, initialSeq);

        Backend extraBe = new Backend(99999L, "192.168.99.99", 9050);
        extraBe.setAlive(true);
        clusterInfo.addBackend(extraBe);
        new MockUp<TabletScheduler>() {
            @Mock
            public ClusterLoadStatistic getClusterLoadStatistic() {
                return new ClusterLoadStatistic(
                        clusterInfo,
                        globalStateMgr.getTabletInvertedIndex());
            }
        };

        try {
            boolean changed = Deencapsulation.invoke(balancer, "relocateAndBalancePerGroup");
            Assertions.assertTrue(changed);
            Assertions.assertTrue(colocateIndex.isGroupUnstable(gid1), "Primary group must be marked unstable");
            Assertions.assertTrue(colocateIndex.isGroupUnstable(gid2), "Cross-DB colocated group must be marked unstable");
        } finally {
            clusterInfo.dropBackend(extraBe);
            colocateIndex.removeTable(t1.getId(), t1, false);
            colocateIndex.removeTable(t2.getId(), t2, false);
        }
    }

    @Test
    public void testMatchGroupsStopsImmediatelyWhenInterruptedDuringBlockingAdd() throws Exception {
        starRocksAssert.withDatabase("db_match_groups_intr").useDatabase("db_match_groups_intr")
                .withTable("CREATE TABLE db_match_groups_intr.t_intr_1(id INT NOT NULL) " +
                        "distributed by hash(`id`) buckets 1 " +
                        "properties('replication_num' = '1', 'colocate_with' = 'grp_intr_1');")
                .withTable("CREATE TABLE db_match_groups_intr.t_intr_2(id INT NOT NULL) " +
                        "distributed by hash(`id`) buckets 1 " +
                        "properties('replication_num' = '1', 'colocate_with' = 'grp_intr_2');");

        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        Database db = globalStateMgr.getLocalMetastore().getDb("db_match_groups_intr");
        OlapTable t1 = (OlapTable) globalStateMgr.getLocalMetastore().getTable(db.getFullName(), "t_intr_1");
        OlapTable t2 = (OlapTable) globalStateMgr.getLocalMetastore().getTable(db.getFullName(), "t_intr_2");
        ColocateTableIndex colocateIndex = globalStateMgr.getColocateTableIndex();
        GroupId group1 = colocateIndex.getGroup(t1.getId());
        GroupId group2 = colocateIndex.getGroup(t2.getId());

        try {
            // Make group1 mismatched so it enters blockingAddTabletCtxToScheduler
            colocateIndex.addBackendsPerBucketSeq(group1,
                    Lists.<List<Long>>newArrayList(Lists.newArrayList(99999999L)));
            // Keep group2 healthy but currently marked unstable so scanning it would emit markGroupStable EditLog
            colocateIndex.markGroupUnstable(group2, false);
            Assertions.assertTrue(colocateIndex.isGroupUnstable(group2));

            Set<GroupId> scannedGroupIds = new HashSet<>();
            AtomicInteger editLogMarkCalls = new AtomicInteger(0);
            new MockUp<ColocateTableIndex>() {
                @Mock
                public Set<GroupId> getAllGroupIds() {
                    LinkedHashSet<GroupId> ordered = new LinkedHashSet<>();
                    ordered.add(group1);
                    ordered.add(group2);
                    return ordered;
                }

                @Mock
                public List<Long> getAllTableIds(mockit.Invocation inv, GroupId groupId) {
                    scannedGroupIds.add(groupId);
                    return inv.proceed(groupId);
                }

                @Mock
                public void markGroupStable(mockit.Invocation inv, GroupId groupId, boolean needEditLog) {
                    if (needEditLog) {
                        editLogMarkCalls.incrementAndGet();
                    }
                    inv.proceed(groupId, needEditLog);
                }

                @Mock
                public void markGroupUnstable(mockit.Invocation inv, GroupId groupId, boolean needEditLog) {
                    if (needEditLog) {
                        editLogMarkCalls.incrementAndGet();
                    }
                    inv.proceed(groupId, needEditLog);
                }
            };

            new MockUp<LocalTablet>() {
                @Mock
                public boolean readyToBeRepaired(TabletHealthStatus status, TabletSchedCtx.Priority priority) {
                    return true;
                }
            };

            AtomicInteger blockingAddCalls = new AtomicInteger(0);
            new MockUp<TabletScheduler>() {
                @Mock
                public Pair<Boolean, Long> blockingAddTabletCtxToScheduler(TabletSchedCtx ctx, boolean force,
                                                                           YieldableLock heldLock) {
                    blockingAddCalls.incrementAndGet();
                    Thread.currentThread().interrupt();
                    return Pair.create(false, 10L);
                }
            };

            Deencapsulation.invoke(balancer, "matchGroups");

            Assertions.assertTrue(Thread.currentThread().isInterrupted(),
                    "Interrupt status must remain set for caller");
            Assertions.assertEquals(1, blockingAddCalls.get(),
                    "Should only attempt blockingAdd once before aborting on interrupt");
            Assertions.assertFalse(scannedGroupIds.contains(group2),
                    "matchGroups must stop immediately without scanning remaining groups");
            Assertions.assertEquals(0, editLogMarkCalls.get(),
                    "matchGroups must not emit EditLog writes on an interrupted thread");
            Assertions.assertTrue(colocateIndex.isGroupUnstable(group2),
                    "Remaining group must not be marked stable after interrupt");
        } finally {
            Thread.interrupted();
            colocateIndex.removeTable(t1.getId(), t1, false);
            colocateIndex.removeTable(t2.getId(), t2, false);
        }
    }
}
