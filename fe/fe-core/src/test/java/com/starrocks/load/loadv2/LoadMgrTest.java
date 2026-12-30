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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/test/java/org/apache/doris/load/loadv2/LoadManagerTest.java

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

package com.starrocks.load.loadv2;

import com.starrocks.catalog.Database;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.metric.LongCounterMetric;
import com.starrocks.metric.Metric.MetricUnit;
import com.starrocks.metric.MetricRepo;
import com.starrocks.persist.metablock.SRMetaBlockID;
import com.starrocks.persist.metablock.SRMetaBlockReader;
import com.starrocks.persist.metablock.SRMetaBlockReaderV2;
import com.starrocks.persist.metablock.SRMetaBlockWriter;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.ast.BrokerDesc;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Expectations;
import mockit.Injectable;
import mockit.Mocked;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.Collectors;

public class LoadMgrTest {
    private LoadMgr loadManager;
    private final String fieldName = "idToLoadJob";

    @AfterEach
    public void tearDown() throws Exception {
        File file = new File("./loadManagerTest");
        if (file.exists()) {
            file.delete();
        }
    }

    @Test
    public void testSerializationNormal(@Mocked GlobalStateMgr globalStateMgr,
                                        @Injectable Database database,
                                        @Injectable Table table) throws Exception {
        loadManager = new LoadMgr(new LoadJobScheduler());
        LoadJob job1 = new InsertLoadJob("job1", 1L, 1L, System.currentTimeMillis(), "", "", null);
        Deencapsulation.invoke(loadManager, "addLoadJob", job1);

        UtFrameUtils.PseudoImage file = serializeToFile(loadManager);

        LoadMgr newLoadManager = deserializeFromFile(file);

        Map<Long, LoadJob> loadJobs = Deencapsulation.getField(loadManager, fieldName);
        Map<Long, LoadJob> newLoadJobs = Deencapsulation.getField(newLoadManager, fieldName);
        Assertions.assertEquals(loadJobs, newLoadJobs);
    }

    @Test
    public void testSerializationWithJobRemoved(@Mocked GlobalStateMgr globalStateMgr,
                                                @Injectable Database database,
                                                @Injectable Table table) throws Exception {
        loadManager = new LoadMgr(new LoadJobScheduler());
        LoadJob job1 = new InsertLoadJob("job1", 1L, 1L, System.currentTimeMillis(), "", "", null);
        Deencapsulation.invoke(loadManager, "addLoadJob", job1);

        //make job1 don't serialize
        Config.label_keep_max_second = 1;
        Thread.sleep(2000);

        UtFrameUtils.PseudoImage  file = serializeToFile(loadManager);

        LoadMgr newLoadManager = deserializeFromFile(file);
        Map<Long, LoadJob> newLoadJobs = Deencapsulation.getField(newLoadManager, fieldName);

        Assertions.assertEquals(0, newLoadJobs.size());
    }

    @Test
    public void testDeserializationWithJobRemoved(@Mocked GlobalStateMgr globalStateMgr,
                                                @Injectable Database database,
                                                @Injectable Table table) throws Exception {
        Config.label_keep_max_second = 10;

        // 1. serialize 1 job to file
        loadManager = new LoadMgr(new LoadJobScheduler());
        LoadJob job1 = new InsertLoadJob("job1", 1L, 1L, System.currentTimeMillis(), "", "", null);
        Deencapsulation.invoke(loadManager, "addLoadJob", job1);
        UtFrameUtils.PseudoImage  file = serializeToFile(loadManager);

        // 2. read it directly, expect 1 job
        LoadMgr newLoadManager = deserializeFromFile(file);
        Map<Long, LoadJob> newLoadJobs = Deencapsulation.getField(newLoadManager, fieldName);
        Assertions.assertEquals(1, newLoadJobs.size());

        // 3. set max keep second to 1, then read it again
        // the job expired, expect read 0 job
        Config.label_keep_max_second = 1;
        Thread.sleep(2000);
        newLoadManager = deserializeFromFile(file);
        newLoadJobs = Deencapsulation.getField(newLoadManager, fieldName);
        Assertions.assertEquals(0, newLoadJobs.size());
    }

    private UtFrameUtils.PseudoImage serializeToFile(LoadMgr loadManager) throws Exception {
        UtFrameUtils.PseudoImage image = new UtFrameUtils.PseudoImage();
        loadManager.saveLoadJobsV2JsonFormat(image.getImageWriter());
        return image;
    }

    private LoadMgr deserializeFromFile(UtFrameUtils.PseudoImage image) throws Exception {
        LoadMgr loadManager = new LoadMgr(new LoadJobScheduler());
        SRMetaBlockReader reader = new SRMetaBlockReaderV2(image.getJsonReader());
        loadManager.loadLoadJobsV2JsonFormat(reader);
        return loadManager;
    }

    @Test
    public void testRemoveOldLoadJob(@Mocked GlobalStateMgr globalStateMgr,
                                     @Injectable Database db) throws Exception {
        loadManager = new LoadMgr(new LoadJobScheduler());
        int origLabelKeepMaxSecond = Config.label_keep_max_second;
        int origLabelKeepMaxNum = Config.label_keep_max_num;
        Map<Long, LoadJob> idToLoadJob = Deencapsulation.getField(loadManager, "idToLoadJob");
        Map<Long, Map<String, List<LoadJob>>> dbIdToLabelToLoadJobs = Deencapsulation.getField(
                loadManager, "dbIdToLabelToLoadJobs");
        long currentTimeMs = System.currentTimeMillis();

        // finished insert job
        LoadJob job0 = new InsertLoadJob("job0", 0L, 1L, currentTimeMs - 101000, "", "", null);
        job0.id = 10;
        job0.finishTimestamp = currentTimeMs - 101000;
        Deencapsulation.invoke(loadManager, "addLoadJob", job0);

        // broker load job
        // loading
        LoadJob job1 = new BrokerLoadJob(1L, "job1", null, null, null);
        job1.state = JobState.LOADING;
        job1.id = 11;
        Deencapsulation.invoke(loadManager, "addLoadJob", job1);
        // cancelled
        LoadJob job2 = new BrokerLoadJob(1L, "job2", null, null, null);
        job2.finishTimestamp = currentTimeMs - 3000;
        job2.state = JobState.CANCELLED;
        job2.id = 16;
        Deencapsulation.invoke(loadManager, "addLoadJob", job2);
        // finished
        LoadJob job22 = new BrokerLoadJob(1L, "job2", null, null, null);
        job22.finishTimestamp = currentTimeMs - 1000;
        job22.state = JobState.FINISHED;
        job22.id = 12;
        Deencapsulation.invoke(loadManager, "addLoadJob", job22);

        // spark load job
        // etl
        LoadJob job3 = new SparkLoadJob(2L, "job3", null, null);
        job3.state = JobState.ETL;
        job3.id = 13;
        Deencapsulation.invoke(loadManager, "addLoadJob", job3);
        // cancelled
        LoadJob job4 = new SparkLoadJob(2L, "job4", null, null);
        job4.finishTimestamp = currentTimeMs - 51000;
        job4.state = JobState.CANCELLED;
        job4.id = 14;
        Deencapsulation.invoke(loadManager, "addLoadJob", job4);
        // finished
        LoadJob job42 = new SparkLoadJob(2L, "job4", null, null);
        job42.finishTimestamp = currentTimeMs - 2000;
        job42.state = JobState.FINISHED;
        job42.id = 15;
        Deencapsulation.invoke(loadManager, "addLoadJob", job42);

        Assertions.assertEquals(7, idToLoadJob.size());
        Assertions.assertEquals(3, dbIdToLabelToLoadJobs.size());

        // test remove jobs by label_keep_max_second
        // remove db 0, job0
        Config.label_keep_max_second = 100;
        Config.label_keep_max_num = 10;
        loadManager.removeOldLoadJob();
        System.out.println(idToLoadJob);
        Assertions.assertEquals(6, idToLoadJob.size());
        Assertions.assertFalse(idToLoadJob.containsKey(10L));
        Assertions.assertEquals(2, dbIdToLabelToLoadJobs.size());
        Assertions.assertFalse(dbIdToLabelToLoadJobs.containsKey(0L));

        // remove cancelled job4
        Config.label_keep_max_second = 50;
        Config.label_keep_max_num = 10;
        loadManager.removeOldLoadJob();
        System.out.println(idToLoadJob);
        Assertions.assertEquals(5, idToLoadJob.size());
        Assertions.assertFalse(idToLoadJob.containsKey(14L));
        Assertions.assertEquals(2, dbIdToLabelToLoadJobs.size());
        Assertions.assertEquals(1, dbIdToLabelToLoadJobs.get(2L).get("job4").size());

        // test remove jobs by label_keep_max_num
        // remove cancelled job2, finished job4
        Config.label_keep_max_second = 50;
        Config.label_keep_max_num = 3;
        loadManager.removeOldLoadJob();
        System.out.println(idToLoadJob);
        Assertions.assertEquals(3, idToLoadJob.size());
        Assertions.assertFalse(idToLoadJob.containsKey(15L));
        Assertions.assertFalse(idToLoadJob.containsKey(16L));
        Assertions.assertEquals(2, dbIdToLabelToLoadJobs.size());
        Assertions.assertEquals(1, dbIdToLabelToLoadJobs.get(1L).get("job2").size());
        Assertions.assertFalse(dbIdToLabelToLoadJobs.get(2L).containsKey("job4"));

        // remove finished job2
        Config.label_keep_max_second = 50;
        Config.label_keep_max_num = 1;
        loadManager.removeOldLoadJob();
        System.out.println(idToLoadJob);
        Assertions.assertEquals(2, idToLoadJob.size());
        Assertions.assertFalse(idToLoadJob.containsKey(12L));
        Assertions.assertEquals(2, dbIdToLabelToLoadJobs.size());
        Assertions.assertFalse(dbIdToLabelToLoadJobs.get(1L).containsKey("job2"));

        // recover config
        Config.label_keep_max_second = origLabelKeepMaxSecond;
        Config.label_keep_max_num = origLabelKeepMaxNum;
    }

    @Test
    public void testRemoveOldLoadJobKeepsJobsLoadsHistoryHasNotSynced(@Mocked GlobalStateMgr globalStateMgr,
                                                                      @Mocked WarehouseManager warehouseMgr)
            throws Exception {
        int origLabelKeepMaxSecond = Config.label_keep_max_second;
        int origLabelKeepMaxNum = Config.label_keep_max_num;
        Config.label_keep_max_second = 3600;
        Config.label_keep_max_num = 2;
        try {
            long currentTimeMs = System.currentTimeMillis();
            // six finished jobs, the oldest finished 6 s ago and the newest 1 s ago
            loadManager = newLoadMgrWithFinishedJobs(currentTimeMs, 6);
            Map<Long, LoadJob> idToLoadJob = Deencapsulation.getField(loadManager, "idToLoadJob");

            // loads_history has the three that finished more than 3.5 s ago: they go, the other three stay
            loadManager.setLoadsHistorySyncedBeforeMs(currentTimeMs - 3500);
            loadManager.removeOldLoadJob();
            Assertions.assertEquals(Set.of(4L, 5L, 6L), idToLoadJob.keySet());

            // once synced, the next cleanup trims them to label_keep_max_num
            loadManager.setLoadsHistorySyncedBeforeMs(currentTimeMs - 1500);
            loadManager.removeOldLoadJob();
            Assertions.assertEquals(Set.of(5L, 6L), idToLoadJob.keySet());

            // with nothing synced, at most twice label_keep_max_num jobs stay
            loadManager = newLoadMgrWithFinishedJobs(currentTimeMs, 6);
            idToLoadJob = Deencapsulation.getField(loadManager, "idToLoadJob");
            loadManager.setLoadsHistorySyncedBeforeMs(0L);
            loadManager.removeOldLoadJob();
            Assertions.assertEquals(Set.of(3L, 4L, 5L, 6L), idToLoadJob.keySet());
        } finally {
            Config.label_keep_max_second = origLabelKeepMaxSecond;
            Config.label_keep_max_num = origLabelKeepMaxNum;
        }
    }

    // finished broker load jobs 1..n, job i finishing (n + 1 - i) seconds before currentTimeMs
    private static LoadMgr newLoadMgrWithFinishedJobs(long currentTimeMs, int n) throws Exception {
        LoadMgr loadMgr = new LoadMgr(new LoadJobScheduler());
        for (int i = 1; i <= n; i++) {
            LoadJob job = new BrokerLoadJob(1L, "lh_job" + i, null, null, null);
            job.id = i;
            job.state = JobState.FINISHED;
            job.finishTimestamp = currentTimeMs - (n + 1 - i) * 1000L;
            Deencapsulation.invoke(loadMgr, "addLoadJob", job);
        }
        return loadMgr;
    }

    // One expired job cannot be removed. The round goes on with the other jobs and counts the failure once. The job
    // that failed has left idToLoadJob and keeps its label entry, as it did when its failure ended the round.
    @Test
    public void testRemoveOldLoadJobGoesOnAfterOneJobFails(@Mocked GlobalStateMgr globalStateMgr,
                                                           @Mocked WarehouseManager warehouseMgr) throws Exception {
        int origLabelKeepMaxSecond = Config.label_keep_max_second;
        boolean savedHasInit = MetricRepo.hasInit;
        LongCounterMetric savedCounter = MetricRepo.COUNTER_LOAD_CLEANUP_FAILED;
        MetricRepo.COUNTER_LOAD_CLEANUP_FAILED = new LongCounterMetric("cleanup_failed_total", MetricUnit.OPERATIONS, "test");
        MetricRepo.hasInit = true;
        // every finished job is expired
        Config.label_keep_max_second = -1;
        try {
            loadManager = newLoadMgrWithFinishedJobs(System.currentTimeMillis(), 4);
            Map<Long, LoadJob> idToLoadJob = Deencapsulation.getField(loadManager, "idToLoadJob");
            LoadJob failing = idToLoadJob.get(2L);
            failRemovalOf(loadManager, failing);

            loadManager.removeOldLoadJob();

            Assertions.assertTrue(idToLoadJob.isEmpty());
            Map<Long, Map<String, List<LoadJob>>> dbIdToLabelToLoadJobs =
                    Deencapsulation.getField(loadManager, "dbIdToLabelToLoadJobs");
            Map<String, List<LoadJob>> labelToLoadJobs = dbIdToLabelToLoadJobs.get(1L);
            Assertions.assertEquals(Set.of("lh_job2"), labelToLoadJobs.keySet());
            Assertions.assertEquals(List.of(failing), labelToLoadJobs.get("lh_job2"));
            Assertions.assertEquals(1L, MetricRepo.COUNTER_LOAD_CLEANUP_FAILED.getValue().longValue());
        } finally {
            Config.label_keep_max_second = origLabelKeepMaxSecond;
            MetricRepo.hasInit = savedHasInit;
            MetricRepo.COUNTER_LOAD_CLEANUP_FAILED = savedCounter;
        }
    }

    // A job whose removal fails has left idToLoadJob all the same, so it uses up its share of the jobs to remove by
    // count. Otherwise every failure would remove one more job that label_keep_max_num allows to stay.
    @Test
    public void testFailedLoadJobCountsAgainstRemovalQuota(@Mocked GlobalStateMgr globalStateMgr,
                                                           @Mocked WarehouseManager warehouseMgr) throws Exception {
        int origLabelKeepMaxSecond = Config.label_keep_max_second;
        int origLabelKeepMaxNum = Config.label_keep_max_num;
        boolean savedHasInit = MetricRepo.hasInit;
        LongCounterMetric savedCounter = MetricRepo.COUNTER_LOAD_CLEANUP_FAILED;
        MetricRepo.COUNTER_LOAD_CLEANUP_FAILED = new LongCounterMetric("cleanup_failed_total", MetricUnit.OPERATIONS, "test");
        MetricRepo.hasInit = true;
        // none of the jobs is old enough, and the count allows for two fewer than there are
        Config.label_keep_max_second = 3600;
        Config.label_keep_max_num = 4;
        try {
            // six finished jobs, the oldest finished 6 s ago: the two to remove are jobs 1 and 2
            loadManager = newLoadMgrWithFinishedJobs(System.currentTimeMillis(), 6);
            Map<Long, LoadJob> idToLoadJob = Deencapsulation.getField(loadManager, "idToLoadJob");
            failRemovalOf(loadManager, idToLoadJob.get(1L));

            loadManager.removeOldLoadJob();

            // exactly two have left idToLoadJob: the one that failed and the one after it
            Assertions.assertEquals(Set.of(3L, 4L, 5L, 6L), idToLoadJob.keySet());
            Assertions.assertEquals(1L, MetricRepo.COUNTER_LOAD_CLEANUP_FAILED.getValue().longValue());
        } finally {
            Config.label_keep_max_second = origLabelKeepMaxSecond;
            Config.label_keep_max_num = origLabelKeepMaxNum;
            MetricRepo.hasInit = savedHasInit;
            MetricRepo.COUNTER_LOAD_CLEANUP_FAILED = savedCounter;
        }
    }

    // The checkpoint worker removes the old jobs of a throwaway copy of the state. A failure there is not reported:
    // the serving LoadMgr still holds the jobs and counts its own failures.
    @Test
    public void testLoadCleanupFailureOnCheckpointThreadIsNotCounted(@Mocked GlobalStateMgr globalStateMgr,
                                                                     @Mocked WarehouseManager warehouseMgr)
            throws Exception {
        int origLabelKeepMaxSecond = Config.label_keep_max_second;
        boolean savedHasInit = MetricRepo.hasInit;
        LongCounterMetric savedCounter = MetricRepo.COUNTER_LOAD_CLEANUP_FAILED;
        MetricRepo.COUNTER_LOAD_CLEANUP_FAILED = new LongCounterMetric("cleanup_failed_total", MetricUnit.OPERATIONS, "test");
        MetricRepo.hasInit = true;
        Config.label_keep_max_second = -1;
        try {
            new Expectations() {
                {
                    GlobalStateMgr.isCheckpointThread();
                    minTimes = 0;
                    result = true;
                }
            };
            loadManager = newLoadMgrWithFinishedJobs(System.currentTimeMillis(), 2);
            Map<Long, LoadJob> idToLoadJob = Deencapsulation.getField(loadManager, "idToLoadJob");
            failRemovalOf(loadManager, idToLoadJob.get(1L));

            loadManager.removeOldLoadJob();

            Assertions.assertTrue(idToLoadJob.isEmpty());
            Assertions.assertEquals(0L, MetricRepo.COUNTER_LOAD_CLEANUP_FAILED.getValue().longValue());
        } finally {
            Config.label_keep_max_second = origLabelKeepMaxSecond;
            MetricRepo.hasInit = savedHasInit;
            MetricRepo.COUNTER_LOAD_CLEANUP_FAILED = savedCounter;
        }
    }

    // Makes the removal of this job fail after the job has left idToLoadJob, by breaking the list of its label.
    private static void failRemovalOf(LoadMgr loadMgr, LoadJob job) {
        List<LoadJob> brokenList = new CopyOnWriteArrayList<LoadJob>(List.of(job)) {
            @Override
            public boolean remove(Object o) {
                throw new IllegalStateException("injected failure");
            }
        };
        Map<Long, Map<String, List<LoadJob>>> dbIdToLabelToLoadJobs =
                Deencapsulation.getField(loadMgr, "dbIdToLabelToLoadJobs");
        dbIdToLabelToLoadJobs.get(job.getDbId()).put(job.getLabel(), brokenList);
    }

    @Test
    public void testLoadJsonImage(@Mocked GlobalStateMgr globalStateMgr,
                                  @Injectable Database db) throws Exception {
        LoadMgr loadManager = new LoadMgr(new LoadJobScheduler());
        LoadJob loadJob1 = new InsertLoadJob("job0", 0L, 1L, System.currentTimeMillis(), "", "", null);
        loadJob1.id = 1L;
        loadManager.replayCreateLoadJob(loadJob1);

        LoadJob loadJob2 = new BrokerLoadJob(1L, "job1", new BrokerDesc("DUMMY", new HashMap<>()), null, null);
        loadJob2.id = 2L;
        loadManager.replayCreateLoadJob(loadJob2);

        LoadJob loadJob3 = new SparkLoadJob(2L, "job3", null, null);
        loadJob3.id = 3L;
        loadManager.replayCreateLoadJob(loadJob3);

        UtFrameUtils.PseudoImage image = new UtFrameUtils.PseudoImage();

        loadManager.saveLoadJobsV2JsonFormat(image.getImageWriter());

        LoadMgr loadManager2 = new LoadMgr(new LoadJobScheduler());
        SRMetaBlockReader reader = new SRMetaBlockReaderV2(image.getJsonReader());
        loadManager2.loadLoadJobsV2JsonFormat(reader);
        reader.close();

        Map<Long, LoadJob> idToLoadJob = Deencapsulation.getField(loadManager2, "idToLoadJob");

        Assertions.assertEquals(3, idToLoadJob.size());
    }

    @Test
    public void testGetLoadJobsByDb(@Mocked GlobalStateMgr globalStateMgr) throws MetaNotFoundException {
        LoadMgr loadMgr = new LoadMgr(new LoadJobScheduler());
        LoadJob job1 = new InsertLoadJob("job1", 1L, 1L, System.currentTimeMillis(), "", "", null);
        Deencapsulation.invoke(loadMgr, "addLoadJob", job1);
        Assertions.assertTrue(loadMgr.getLoadJobsByDb(2L, "job1", true).isEmpty());
        Assertions.assertEquals(1, loadMgr.getLoadJobsByDb(1L, "job1", true).size());
    }

    @Test
    public void testGetRunningLoadCount() {
        BrokerLoadJob brokerLoadJob = new BrokerLoadJob();
        brokerLoadJob.setId(1);
        brokerLoadJob.setLabel("label1");
        brokerLoadJob.setState(JobState.LOADING);
        brokerLoadJob.setWarehouseId(1);

        InsertLoadJob insertLoadJob = new InsertLoadJob();
        insertLoadJob.setId(2);
        insertLoadJob.setLabel("label2");
        insertLoadJob.setState(JobState.LOADING);
        insertLoadJob.setWarehouseId(2);

        SparkLoadJob sparkLoadJob = new SparkLoadJob();
        sparkLoadJob.setId(3);
        sparkLoadJob.setLabel("label3");
        sparkLoadJob.setState(JobState.LOADING);
        sparkLoadJob.setWarehouseId(3);

        LoadMgr loadMgr = new LoadMgr(null);
        loadMgr.addLoadJob(brokerLoadJob);
        loadMgr.addLoadJob(insertLoadJob);
        loadMgr.addLoadJob(sparkLoadJob);

        Map<Long, Long> result = loadMgr.getRunningLoadCount();
        Assertions.assertEquals(2, result.size());
        Assertions.assertEquals(Long.valueOf(1), result.get(1L));
        Assertions.assertEquals(Long.valueOf(1), result.get(3L));
    }

    @Test
    public void testReplayEndLoadJobRemovesExpiredJob(@Mocked GlobalStateMgr globalStateMgr)
            throws Exception {
        LoadMgr loadMgr = new LoadMgr(new LoadJobScheduler());

        // Prepare an Insert job that is already finished a long time ago
        long now = System.currentTimeMillis();
        InsertLoadJob insertJob = new InsertLoadJob("end_label", 100L, 1L, now, "", "", null);
        insertJob.id = 1001L;
        insertJob.state = JobState.FINISHED;
        insertJob.finishTimestamp = now - 10_000L; // 10s ago
        Deencapsulation.invoke(loadMgr, "addLoadJob", insertJob);

        // Force expiry threshold to 1 second
        int origKeep = Config.label_keep_max_second;
        Config.label_keep_max_second = 1;

        // Replay end operation which should trigger removal when expired
        com.starrocks.load.EtlStatus status = new com.starrocks.load.EtlStatus();
        LoadJobFinalOperation op = new LoadJobFinalOperation(
                insertJob.id, status, 100, now - 20_000L, insertJob.finishTimestamp, JobState.FINISHED, null);
        loadMgr.replayEndLoadJob(op);

        Map<Long, LoadJob> idToLoadJob = Deencapsulation.getField(loadMgr, "idToLoadJob");
        Map<Long, Map<String, List<LoadJob>>> dbIdToLabelToLoadJobs = Deencapsulation.getField(
                loadMgr, "dbIdToLabelToLoadJobs");

        // The job should be removed
        Assertions.assertFalse(idToLoadJob.containsKey(insertJob.id));
        Assertions.assertTrue(dbIdToLabelToLoadJobs.getOrDefault(100L, new HashMap<>()).get("end_label") == null);

        // recover config
        Config.label_keep_max_second = origKeep;
    }

    @Test
    public void testReplayUpdateLoadJobStateInfoRemovesExpiredJob(@Mocked GlobalStateMgr globalStateMgr) 
                throws Exception {
        LoadMgr loadMgr = new LoadMgr(new LoadJobScheduler());

        // Prepare an Insert job that is already finished and expired
        long now = System.currentTimeMillis();
        InsertLoadJob insertJob = new InsertLoadJob("insert_label", 200L, 1L, now, "", "", null);
        insertJob.id = 2002L;
        insertJob.state = JobState.FINISHED;
        insertJob.finishTimestamp = now - 10_000L; // 10s ago
        Deencapsulation.invoke(loadMgr, "addLoadJob", insertJob);

        int origKeep = Config.label_keep_max_second;
        Config.label_keep_max_second = 1; // make it expired

        // Replay state update to FINISHED (state remains completed), which should
        // trigger removal due to expiry
        LoadJob.LoadJobStateUpdateInfo info = new LoadJob.LoadJobStateUpdateInfo(
                insertJob.id, JobState.FINISHED, 12345L, now - 20_000L);
        loadMgr.replayUpdateLoadJobStateInfo(info);

        Map<Long, LoadJob> idToLoadJob = Deencapsulation.getField(loadMgr, "idToLoadJob");
        Map<Long, Map<String, List<LoadJob>>> dbIdToLabelToLoadJobs = Deencapsulation.getField(
                loadMgr, "dbIdToLabelToLoadJobs");

        Assertions.assertFalse(idToLoadJob.containsKey(insertJob.id));
        Assertions.assertTrue(dbIdToLabelToLoadJobs.getOrDefault(200L, new HashMap<>()).get("insert_label") == null);

        // recover config
        Config.label_keep_max_second = origKeep;
    }

    @Test
    public void testRemoveLoadJobsByDb(@Mocked GlobalStateMgr globalStateMgr,
                                       @Injectable Database db1,
                                       @Injectable Database db2) throws Exception {
        LoadMgr loadMgr = new LoadMgr(new LoadJobScheduler());

        // Create load jobs for database 1
        long dbId1 = 100L;
        InsertLoadJob job1 = new InsertLoadJob("label1", dbId1, 1L, System.currentTimeMillis(), "", "", null);
        job1.id = 1001L;
        job1.state = JobState.FINISHED;
        Deencapsulation.invoke(loadMgr, "addLoadJob", job1);

        InsertLoadJob job2 = new InsertLoadJob("label2", dbId1, 1L, System.currentTimeMillis(), "", "", null);
        job2.id = 1002L;
        job2.state = JobState.LOADING;
        Deencapsulation.invoke(loadMgr, "addLoadJob", job2);

        // Create load jobs for database 2
        long dbId2 = 200L;
        InsertLoadJob job3 = new InsertLoadJob("label3", dbId2, 2L, System.currentTimeMillis(), "", "", null);
        job3.id = 2001L;
        job3.state = JobState.FINISHED;
        Deencapsulation.invoke(loadMgr, "addLoadJob", job3);

        InsertLoadJob job4 = new InsertLoadJob("label4", dbId2, 2L, System.currentTimeMillis(), "", "", null);
        job4.id = 2002L;
        job4.state = JobState.CANCELLED;
        Deencapsulation.invoke(loadMgr, "addLoadJob", job4);

        // Verify all jobs are added
        Map<Long, LoadJob> idToLoadJob = Deencapsulation.getField(loadMgr, "idToLoadJob");
        Map<Long, Map<String, List<LoadJob>>> dbIdToLabelToLoadJobs = Deencapsulation.getField(
                loadMgr, "dbIdToLabelToLoadJobs");

        Assertions.assertEquals(4, idToLoadJob.size());
        Assertions.assertTrue(dbIdToLabelToLoadJobs.containsKey(dbId1));
        Assertions.assertTrue(dbIdToLabelToLoadJobs.containsKey(dbId2));
        Assertions.assertEquals(2, dbIdToLabelToLoadJobs.get(dbId1).size());
        Assertions.assertEquals(2, dbIdToLabelToLoadJobs.get(dbId2).size());

        // Remove all jobs for database 1
        loadMgr.removeLoadJobsByDb(dbId1);

        // Verify jobs for database 1 are removed
        Assertions.assertEquals(2, idToLoadJob.size());
        Assertions.assertFalse(idToLoadJob.containsKey(job1.id));
        Assertions.assertFalse(idToLoadJob.containsKey(job2.id));
        Assertions.assertTrue(idToLoadJob.containsKey(job3.id));
        Assertions.assertTrue(idToLoadJob.containsKey(job4.id));

        // Verify database 1 is removed from dbIdToLabelToLoadJobs
        Assertions.assertFalse(dbIdToLabelToLoadJobs.containsKey(dbId1));
        Assertions.assertTrue(dbIdToLabelToLoadJobs.containsKey(dbId2));

        // Remove all jobs for database 2
        loadMgr.removeLoadJobsByDb(dbId2);

        // Verify all jobs are removed
        Assertions.assertEquals(0, idToLoadJob.size());
        Assertions.assertFalse(dbIdToLabelToLoadJobs.containsKey(dbId2));
        Assertions.assertEquals(0, dbIdToLabelToLoadJobs.size());
    }

    @Test
    public void testGetLoadJobsWhileItsLabelGetsAnotherJob() {
        LoadMgr loadMgr = new LoadMgr(null);
        loadMgr.addLoadJob(newInsertLoadJob(1L, 100L, "same_label"));

        assertScanSurvivesRegistrationToItsLabel(loadMgr, 100L, "same_label");
    }

    @Test
    public void testGetLoadJobsFromImageWhileItsLabelGetsAnotherJob(@Mocked GlobalStateMgr globalStateMgr)
            throws Exception {
        LoadMgr source = new LoadMgr(new LoadJobScheduler());
        LoadJob job = new InsertLoadJob("same_label", 100L, 1L, System.currentTimeMillis(), "", "", null);
        job.id = 1L;
        // an unfinished job is saved whatever label_keep_max_second is
        job.state = JobState.LOADING;
        source.addLoadJob(job);

        LoadMgr loaded = deserializeFromFile(serializeToFile(source));
        // the label's list is the one that loading the image made
        assertJobIds(List.of(1L), loaded.getLoadJobsByDb(100L, "same_label", true));

        assertScanSurvivesRegistrationToItsLabel(loaded, 100L, "same_label");
    }

    // Adds a job to the label while getLoadJobs is scanning that label's list, as an INSERT that registers without the
    // write lock does. The label has job 1 only. The scan returns what the list held when it reached it.
    private static void assertScanSurvivesRegistrationToItsLabel(LoadMgr loadMgr, long dbId, String label) {
        LabelReadHookJob scanned = new LabelReadHookJob(1001L, dbId, label);
        LoadJob registered = newInsertLoadJob(1002L, dbId, label);
        loadMgr.addLoadJob(scanned);
        scanned.runAtLabelRead(1, () -> loadMgr.addLoadJob(registered));

        assertJobIds(List.of(1L, 1001L), loadMgr.getLoadJobs(label));
        Assertions.assertTrue(scanned.ran());
        assertJobIds(List.of(1L, 1001L, 1002L), loadMgr.getLoadJobs(label));
    }

    @Test
    public void testAddLoadJobWhileLastJobOfItsDatabaseIsRemovedAtFirstLabelRead() {
        // addLoadJob reads the label at least once, so this removal runs
        Assertions.assertTrue(addWhileLastOtherJobOfLabelIsRemoved(1));
    }

    @Test
    public void testAddLoadJobWhileLastJobOfItsLabelIsRemovedAtSecondLabelRead() {
        // The old addLoadJob read the label again between checking that the label had a list and getting the list, and
        // the removal there made it throw NullPointerException. addLoadJob now reads the label once, so the removal does
        // not run.
        addWhileLastOtherJobOfLabelIsRemoved(2);
    }

    // Removes the label's only other job at the given read of the label by addLoadJob, which drops the label and the
    // database from dbIdToLabelToLoadJobs while the job is being added. Both indexes then hold the added job, and the
    // other job only if the removal did not run. Returns whether the removal ran.
    private static boolean addWhileLastOtherJobOfLabelIsRemoved(int labelRead) {
        LoadMgr loadMgr = new LoadMgr(null);
        LoadJob finished = newInsertLoadJob(1L, 100L, "reused_label");
        finished.state = JobState.FINISHED;
        loadMgr.addLoadJob(finished);

        LabelReadHookJob added = new LabelReadHookJob(2L, 100L, "reused_label");
        added.runAtLabelRead(labelRead, () -> removeLoadJob(loadMgr, finished));
        loadMgr.addLoadJob(added);
        // a read under the read lock must not run the removal, which takes the write lock
        added.runAtLabelRead(0, null);

        boolean removed = added.ran();
        if (removed) {
            assertListed(loadMgr, 100L, "reused_label", added);
            Assertions.assertNull(loadMgr.getLoadJob(finished.getId()));
        } else {
            assertListed(loadMgr, 100L, "reused_label", finished, added);
        }
        return removed;
    }

    @Test
    public void testRemoveOldLoadJobWhileAnExpiredJobIsReplayed() throws Exception {
        // the first job of its database, and a job of a database that another label keeps in dbIdToLabelToLoadJobs
        removeOldLoadJobOnceReplayedJobIsInIdToLoadJob(false);
        removeOldLoadJobOnceReplayedJobIsInIdToLoadJob(true);
    }

    // A finished job, such as one that failover copies from another cluster, is replayed without the write lock and has
    // expired by then. The cleanup finds the jobs to remove in idToLoadJob, so a cleanup on another thread starts right
    // after the job goes in there, and the replay goes on once that cleanup has finished or waits for it. The cleanup
    // removes the job, so the job must be in neither index at the end: a label entry left without the job in idToLoadJob
    // stays until the FE restarts, since no later cleanup finds it.
    private static void removeOldLoadJobOnceReplayedJobIsInIdToLoadJob(boolean dbHasAnotherLabel) throws Exception {
        LoadMgr loadMgr = new LoadMgr(null);
        PutHookMap idToLoadJob = new PutHookMap();
        Deencapsulation.setField(loadMgr, "idToLoadJob", idToLoadJob);
        LoadJob loading = newInsertLoadJob(1L, 100L, "loading_label");
        loading.state = JobState.LOADING;
        if (dbHasAnotherLabel) {
            loadMgr.addLoadJob(loading);
        }

        LoadJob replayed = newInsertLoadJob(2L, 100L, "expired_label");
        replayed.state = JobState.FINISHED;
        replayed.finishTimestamp = System.currentTimeMillis() - (Config.label_keep_max_second + 60) * 1000L;
        FutureTask<Void> cleanup = new FutureTask<>(loadMgr::removeOldLoadJob, null);
        Thread cleanupThread = new Thread(cleanup);
        idToLoadJob.runAfterPut(replayed.getId(), () -> {
            cleanupThread.start();
            awaitDoneOrBlockedByCurrentThread(cleanupThread);
        });
        loadMgr.replayCreateLoadJob(replayed);
        Assertions.assertTrue(idToLoadJob.ran());
        cleanup.get(30, TimeUnit.SECONDS);

        Assertions.assertNull(loadMgr.getLoadJob(replayed.getId()));
        Assertions.assertTrue(loadMgr.getLoadJobsByDb(100L, "expired_label", true).isEmpty());
        if (dbHasAnotherLabel) {
            assertListed(loadMgr, 100L, "loading_label", loading);
        } else {
            Map<Long, Map<String, List<LoadJob>>> dbIdToLabelToLoadJobs =
                    Deencapsulation.getField(loadMgr, "dbIdToLabelToLoadJobs");
            Assertions.assertFalse(dbIdToLabelToLoadJobs.containsKey(100L));
        }
    }

    // Waits until the thread has finished or waits for a lock that the current thread holds, such as the one that
    // ConcurrentHashMap.compute holds on the entry it computes.
    private static void awaitDoneOrBlockedByCurrentThread(Thread thread) {
        ThreadMXBean threads = ManagementFactory.getThreadMXBean();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (thread.getState() != Thread.State.TERMINATED) {
            ThreadInfo info = threads.getThreadInfo(thread.getId());
            if (info != null && info.getLockOwnerId() == Thread.currentThread().getId()) {
                return;
            }
            Assertions.assertTrue(System.nanoTime() < deadline, "the cleanup neither finished nor waited for the replay");
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
        }
    }

    @Test
    public void testJobListedUnderItsLabelIsFoundById() {
        LoadMgr loadMgr = new LoadMgr(null);
        LoadJob first = newInsertLoadJob(1L, 100L, "same_label");
        loadMgr.addLoadJob(first);
        // A query can list the jobs of a label and then look one up by its id, as information_schema.loads does for a
        // JOB_ID. The label's list looks up every job it has each time jobs go into it, which is when a scan can see them.
        IdCheckingList list = new IdCheckingList(loadMgr, first);
        Map<Long, Map<String, List<LoadJob>>> dbIdToLabelToLoadJobs =
                Deencapsulation.getField(loadMgr, "dbIdToLabelToLoadJobs");
        dbIdToLabelToLoadJobs.get(100L).put("same_label", list);

        LoadJob second = newInsertLoadJob(2L, 100L, "same_label");
        loadMgr.addLoadJob(second);
        Assertions.assertEquals(1, list.checks());
        Assertions.assertEquals(List.of(), list.notFoundById());
        assertListed(loadMgr, 100L, "same_label", first, second);
    }

    @Test
    public void testLoadImageWithSeveralJobsUnderALabel(@Mocked GlobalStateMgr globalStateMgr) throws Exception {
        // the INSERTs of a transaction under one label, out of id order and with a job of another label between them,
        // and the same label in another database
        List<LoadJob> imageJobs = List.of(newLoadingJob(3L, 100L, "txn_label"), newLoadingJob(1L, 100L, "txn_label"),
                newLoadingJob(4L, 100L, "other_label"), newLoadingJob(2L, 100L, "txn_label"),
                newLoadingJob(5L, 200L, "txn_label"));
        // written in this order, as saveLoadJobsV2JsonFormat writes the jobs it saves
        UtFrameUtils.PseudoImage image = new UtFrameUtils.PseudoImage();
        SRMetaBlockWriter writer = image.getImageWriter().getBlockWriter(SRMetaBlockID.LOAD_MGR, 1 + imageJobs.size());
        writer.writeInt(imageJobs.size());
        for (LoadJob job : imageJobs) {
            writer.writeJson(job);
        }
        writer.close();

        LoadMgr loaded = deserializeFromFile(image);
        assertListedInOrder(loaded, 100L, "txn_label", 3L, 1L, 2L);
        assertListedInOrder(loaded, 100L, "other_label", 4L);
        assertListedInOrder(loaded, 200L, "txn_label", 5L);
        Map<Long, LoadJob> loadedIdToLoadJob = Deencapsulation.getField(loaded, "idToLoadJob");
        Assertions.assertEquals(5, loadedIdToLoadJob.size());
    }

    // an unfinished job, which the image keeps whatever label_keep_max_second is
    private static LoadJob newLoadingJob(long id, long dbId, String label) throws Exception {
        LoadJob job = new InsertLoadJob(label, dbId, 1L, System.currentTimeMillis(), "", "", null);
        job.id = id;
        job.state = JobState.LOADING;
        return job;
    }

    // The label lists the jobs with these ids in this order, and idToLoadJob has the same job objects.
    private static void assertListedInOrder(LoadMgr loadMgr, long dbId, String label, Long... ids) {
        List<LoadJob> listed = loadMgr.getLoadJobsByDb(dbId, label, true);
        Assertions.assertEquals(Arrays.asList(ids), listed.stream().map(LoadJob::getId).collect(Collectors.toList()));
        for (LoadJob job : listed) {
            Assertions.assertSame(job, loadMgr.getLoadJob(job.getId()));
        }
    }

    @Test
    public void testConcurrentAddAndRemoveKeepEveryJob() throws Exception {
        LoadMgr loadMgr = new LoadMgr(null);
        ExecutorService executor = Executors.newFixedThreadPool(3);
        try {
            for (int round = 0; round < 2000; round++) {
                long dbId = 10_000L + 3L * round;
                long jobId = 10L * round;

                // two adds to a label while its only job is removed, which empties the label and the database unless an
                // add gets there first
                LoadJob finished = newInsertLoadJob(jobId + 1, dbId, "race_label");
                finished.state = JobState.FINISHED;
                LoadJob first = newInsertLoadJob(jobId + 2, dbId, "race_label");
                LoadJob second = newInsertLoadJob(jobId + 3, dbId, "race_label");
                loadMgr.addLoadJob(finished);
                runAtOnce(executor, () -> loadMgr.addLoadJob(first), () -> loadMgr.addLoadJob(second),
                        () -> removeLoadJob(loadMgr, finished));
                assertListed(loadMgr, dbId, "race_label", first, second);
                Assertions.assertNull(loadMgr.getLoadJob(finished.getId()));

                // the first two adds to a database, under different labels
                long emptyDbId = dbId + 1;
                LoadJob firstOfA = newInsertLoadJob(jobId + 4, emptyDbId, "label_a");
                LoadJob firstOfB = newInsertLoadJob(jobId + 5, emptyDbId, "label_b");
                runAtOnce(executor, () -> loadMgr.addLoadJob(firstOfA), () -> loadMgr.addLoadJob(firstOfB));
                assertListed(loadMgr, emptyDbId, "label_a", firstOfA);
                assertListed(loadMgr, emptyDbId, "label_b", firstOfB);

                // adds to two labels while the only job of one of them is removed, which empties that label but not the
                // database
                long twoLabelDbId = dbId + 2;
                LoadJob finishedOfA = newInsertLoadJob(jobId + 6, twoLabelDbId, "label_a");
                finishedOfA.state = JobState.FINISHED;
                LoadJob keptOfB = newInsertLoadJob(jobId + 7, twoLabelDbId, "label_b");
                LoadJob addedToA = newInsertLoadJob(jobId + 8, twoLabelDbId, "label_a");
                LoadJob addedToB = newInsertLoadJob(jobId + 9, twoLabelDbId, "label_b");
                loadMgr.addLoadJob(finishedOfA);
                loadMgr.addLoadJob(keptOfB);
                runAtOnce(executor, () -> loadMgr.addLoadJob(addedToA), () -> loadMgr.addLoadJob(addedToB),
                        () -> removeLoadJob(loadMgr, finishedOfA));
                assertListed(loadMgr, twoLabelDbId, "label_a", addedToA);
                assertListed(loadMgr, twoLabelDbId, "label_b", keptOfB, addedToB);
                Assertions.assertNull(loadMgr.getLoadJob(finishedOfA.getId()));
            }
        } finally {
            executor.shutdownNow();
        }
    }

    // Runs the tasks at the same time, each on its own thread, and rethrows what any of them threw, such as a
    // NullPointerException.
    private static void runAtOnce(ExecutorService executor, Runnable... tasks) throws Exception {
        CyclicBarrier start = new CyclicBarrier(tasks.length);
        List<Future<?>> futures = new ArrayList<>();
        for (Runnable task : tasks) {
            futures.add(executor.submit(() -> {
                start.await();
                task.run();
                return null;
            }));
        }
        for (Future<?> future : futures) {
            future.get(30, TimeUnit.SECONDS);
        }
    }

    // The label lists exactly these jobs, and idToLoadJob has each of them.
    private static void assertListed(LoadMgr loadMgr, long dbId, String label, LoadJob... jobs) {
        assertJobIds(Arrays.stream(jobs).map(LoadJob::getId).collect(Collectors.toList()),
                loadMgr.getLoadJobsByDb(dbId, label, true));
        for (LoadJob job : jobs) {
            Assertions.assertSame(job, loadMgr.getLoadJob(job.getId()));
        }
    }

    // The jobs have exactly the expected ids, each once.
    private static void assertJobIds(List<Long> expectedIds, List<LoadJob> jobs) {
        Assertions.assertEquals(expectedIds.stream().sorted().collect(Collectors.toList()),
                jobs.stream().map(LoadJob::getId).sorted().collect(Collectors.toList()));
    }

    private static InsertLoadJob newInsertLoadJob(long id, long dbId, String label) {
        InsertLoadJob job = new InsertLoadJob();
        job.id = id;
        job.dbId = dbId;
        job.label = label;
        return job;
    }

    private static void removeLoadJob(LoadMgr loadMgr, LoadJob job) {
        Deencapsulation.invoke(loadMgr, "writeLock");
        try {
            Deencapsulation.invoke(loadMgr, "unprotectedRemoveJobRelatedMeta", job);
        } finally {
            Deencapsulation.invoke(loadMgr, "writeUnlock");
        }
    }

    // idToLoadJob that runs an action right after a chosen job goes into it
    private static class PutHookMap extends ConcurrentHashMap<Long, LoadJob> {
        private long hookedId;
        private Runnable action;
        private boolean ran;

        void runAfterPut(long id, Runnable action) {
            this.hookedId = id;
            this.action = action;
        }

        // whether the action has run
        boolean ran() {
            return ran;
        }

        @Override
        public LoadJob put(Long id, LoadJob job) {
            LoadJob previous = super.put(id, job);
            if (action != null && id == hookedId) {
                Runnable toRun = action;
                action = null;
                toRun.run();
                ran = true;
            }
            return previous;
        }
    }

    // A label's list that, each time jobs go into it, looks up in idToLoadJob every job it has.
    private static class IdCheckingList extends CopyOnWriteArrayList<LoadJob> {
        private final LoadMgr loadMgr;
        private final List<Long> notFoundById = new ArrayList<>();
        private int checks;

        IdCheckingList(LoadMgr loadMgr, LoadJob... jobs) {
            super(jobs);
            this.loadMgr = loadMgr;
        }

        @Override
        public boolean add(LoadJob job) {
            boolean added = super.add(job);
            check();
            return added;
        }

        @Override
        public boolean addAll(Collection<? extends LoadJob> jobs) {
            boolean added = super.addAll(jobs);
            check();
            return added;
        }

        private void check() {
            checks++;
            for (LoadJob job : this) {
                if (loadMgr.getLoadJob(job.getId()) != job) {
                    notFoundById.add(job.getId());
                }
            }
        }

        int checks() {
            return checks;
        }

        // the ids of the jobs it had that idToLoadJob did not have at a check
        List<Long> notFoundById() {
            return notFoundById;
        }
    }

    // Runs an action at the n-th read of its label, to place the action at a chosen point of an add or a scan.
    private static class LabelReadHookJob extends InsertLoadJob {
        private int readsLeft;
        private Runnable action;
        private boolean ran;

        LabelReadHookJob(long id, long dbId, String label) {
            this.id = id;
            this.dbId = dbId;
            this.label = label;
        }

        void runAtLabelRead(int read, Runnable action) {
            this.readsLeft = read;
            this.action = action;
        }

        // whether the action has run
        boolean ran() {
            return ran;
        }

        @Override
        public String getLabel() {
            if (action != null && --readsLeft == 0) {
                Runnable toRun = action;
                action = null;
                toRun.run();
                ran = true;
            }
            return label;
        }
    }
}
