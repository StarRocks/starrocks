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

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.common.FeConstants;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.common.util.concurrent.lock.LockHoldDepth;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.load.streamload.AbstractStreamLoadTask;
import com.starrocks.load.streamload.StreamLoadMgr;
import com.starrocks.planner.StreamLoadPlanner;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.DefaultCoordinator;
import com.starrocks.qe.QeProcessorImpl;
import com.starrocks.qe.scheduler.Coordinator;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.thrift.TExecPlanFragmentParams;
import com.starrocks.thrift.TLoadJobType;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TRoutineLoadTask;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.transaction.DatabaseTransactionMgr;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.TransactionState;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class RoutineLoadJobMetaTest {
    private static ConnectContext connectContext;
    private static StarRocksAssert starRocksAssert;

    @BeforeAll
    public static void beforeClass() throws Exception {
        FeConstants.runningUnitTest = true;
        Config.alter_scheduler_interval_millisecond = 100;
        Config.dynamic_partition_enable = true;
        Config.dynamic_partition_check_interval_seconds = 1;
        Config.enable_strict_storage_medium_check = false;
        Config.stream_load_max_txn_num_per_be = 5;
        UtFrameUtils.createMinStarRocksCluster();
        // create connect context
        connectContext = UtFrameUtils.createDefaultCtx();
        starRocksAssert = new StarRocksAssert(connectContext);

        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE site_access_auto (\n" +
                        "    event_day DATETIME NOT NULL,\n" +
                        "    site_id INT DEFAULT '10',\n" +
                        "    city_code VARCHAR(100),\n" +
                        "    user_name VARCHAR(32) DEFAULT '',\n" +
                        "    pv BIGINT DEFAULT '0'\n" +
                        ")\n" +
                        "DUPLICATE KEY(event_day, site_id, city_code, user_name)\n" +
                        "DISTRIBUTED BY RANDOM\n" +
                        "PROPERTIES(\n" +
                        "    \"replication_num\" = \"1\"\n" +
                        ");");
    }

    @Test
    public void testMetaNotFound() {
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        Database db = globalStateMgr.getLocalMetastore().getDb("test");
        RoutineLoadJob routineLoadJob = new KafkaRoutineLoadJob(1L, "rj", db.getId(), 2L, "", "");

        Assertions.assertThrows(MetaNotFoundException.class,
                () -> routineLoadJob.plan(new TUniqueId(1, 2), 1, "", -1L));
    }

    @Test
    public void testTxnNotFound() {
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        Database db = globalStateMgr.getLocalMetastore().getDb("test");
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "site_access_auto");
        RoutineLoadJob routineLoadJob = new KafkaRoutineLoadJob(1L, "rj", db.getId(), table.getId(), "", "");

        Assertions.assertThrows(StarRocksException.class,
                () -> routineLoadJob.plan(new TUniqueId(1, 2), 1, "", -1L));
    }

    @Test
    public void testPlanRegistersNothingWhenTheTxnIsGoneAfterPlanning() throws Exception {
        // plan looks the txn up twice: OlapTableSink does while planning, then plan itself does. A txn aborted by its
        // timeout while plan waited for the table lock can be evicted by LoadLabelCleaner between the two lookups; the
        // failed plan must then leave nothing registered, since nothing would unregister it. The eviction here removes
        // every finished txn of database test: the other tests of this class only read txns they begin themselves.
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getFullName(), "site_access_auto");
        GlobalTransactionMgr txnMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
        DatabaseTransactionMgr dbTxnMgr = txnMgr.getDatabaseTransactionMgr(db.getId());
        KafkaRoutineLoadJob job = new KafkaRoutineLoadJob(105L, "txn_gone_rl_job", db.getId(),
                table.getId(), "localhost:9092", "topic1") {
            @Override
            Coordinator.Factory getCoordinatorFactory() {
                return new DefaultCoordinator.Factory() {
                    @Override
                    public DefaultCoordinator createSyncStreamLoadScheduler(StreamLoadPlanner planner,
                                                                            TNetworkAddress address) {
                        // Planning is done and OlapTableSink found the txn: evict it before plan looks it up again.
                        DefaultCoordinator coord = super.createSyncStreamLoadScheduler(planner, address);
                        Config.label_keep_max_num = 0;
                        dbTxnMgr.removeExpiredTxns(System.currentTimeMillis());
                        return coord;
                    }
                };
            }
        };
        String label = "txn_gone_rl_label";
        long txnId = txnMgr.beginTransaction(db.getId(), Lists.newArrayList(table.getId()), label, null,
                new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, "localhost"),
                TransactionState.LoadJobSourceType.ROUTINE_LOAD_TASK, job.getId(),
                60, job.getComputeResource());
        txnMgr.abortTransaction(db.getId(), txnId, DatabaseTransactionMgr.TXN_TIMEOUT_BY_MANAGER);

        TUniqueId loadId = UUIDUtil.genTUniqueId();
        int savedLabelKeepMaxNum = Config.label_keep_max_num;
        try {
            StarRocksException e = Assertions.assertThrows(StarRocksException.class,
                    () -> job.plan(loadId, txnId, label, -1L));
            Assertions.assertEquals("txn does not exist: " + txnId, e.getMessage());
        } finally {
            Config.label_keep_max_num = savedLabelKeepMaxNum;
        }
        Assertions.assertNull(txnMgr.getTransactionState(db.getId(), txnId));
        Assertions.assertNull(QeProcessorImpl.INSTANCE.getCoordinator(loadId));
        Assertions.assertNull(GlobalStateMgr.getCurrentState().getStreamLoadMgr().getTaskByLabel(label));
    }

    @Test
    public void testPlanPipeline() throws Exception {
        // Cover the pipeline routine load path (Config.enable_pipeline_routine_load + a valid beId):
        // RoutineLoadJob.plan -> LoadPlanner(ROUTINE_LOAD, syncStreamLoad) pinned to the BE ->
        // DefaultCoordinator.buildLocalStreamLoadParams. The mock cluster has backend 10001.
        boolean saved = Config.enable_pipeline_routine_load;
        Config.enable_pipeline_routine_load = true;
        try {
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
            Table table = GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(db.getFullName(), "site_access_auto");
            KafkaRoutineLoadJob job = new KafkaRoutineLoadJob(100L, "pipeline_rl_job", db.getId(),
                    table.getId(), "localhost:9092", "topic1");

            String label = "pipeline_rl_label";
            long txnId = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().beginTransaction(
                    db.getId(), Lists.newArrayList(table.getId()), label, null,
                    new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, "localhost"),
                    TransactionState.LoadJobSourceType.ROUTINE_LOAD_TASK, job.getId(),
                    60, job.getComputeResource());

            TExecPlanFragmentParams params = job.plan(new TUniqueId(6, 7), txnId, label, 10001L);
            Assertions.assertNotNull(params);
            Assertions.assertEquals(TLoadJobType.ROUTINE_LOAD, params.query_options.getLoad_job_type());
            Assertions.assertTrue(params.is_pipeline);
        } finally {
            Config.enable_pipeline_routine_load = saved;
        }
    }

    @Test
    public void testPlanRegistersTheStreamLoadTaskAfterReleasingTheTableLock() throws Exception {
        // StreamLoadMgr.addLoadTask waits for the manager write lock, whose holder can in turn wait for this table's
        // lock (aborting a transaction takes it in OlapTableTxnStateListener.postAbort). If plan still held the table
        // READ lock there, a table writer queued behind it would complete a deadlock cycle.
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getFullName(), "site_access_auto");
        KafkaRoutineLoadJob job = new KafkaRoutineLoadJob(102L, "register_rl_job", db.getId(),
                table.getId(), "localhost:9092", "topic1");
        String label = "register_rl_label";
        long txnId = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().beginTransaction(
                db.getId(), Lists.newArrayList(table.getId()), label, null,
                new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, "localhost"),
                TransactionState.LoadJobSourceType.ROUTINE_LOAD_TASK, job.getId(),
                60, job.getComputeResource());

        int lockDepthBeforePlan = LockHoldDepth.current();
        List<Boolean> writerTookTableLock = new ArrayList<>();
        new MockUp<StreamLoadMgr>() {
            @Mock
            public void addLoadTask(Invocation invocation, AbstractStreamLoadTask task) throws Exception {
                Assertions.assertEquals(lockDepthBeforePlan, LockHoldDepth.current());
                ExecutorService writer = Executors.newSingleThreadExecutor();
                try {
                    writerTookTableLock.add(writer.submit(() -> {
                        Locker locker = new Locker();
                        if (!locker.tryLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(table.getId()),
                                LockType.WRITE, 10, TimeUnit.SECONDS)) {
                            return false;
                        }
                        locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(table.getId()),
                                LockType.WRITE);
                        return true;
                    }).get());
                } finally {
                    writer.shutdownNow();
                }
                invocation.proceed(task);
            }
        };

        Assertions.assertNotNull(job.plan(new TUniqueId(8, 9), txnId, label, -1L));
        Assertions.assertEquals(List.of(true), writerTookTableLock);
        Assertions.assertNotNull(GlobalStateMgr.getCurrentState().getStreamLoadMgr().getTaskByLabel(label));
    }

    @Test
    public void testPulsarTaskPlanPipeline() throws Exception {
        // Cover PulsarTaskInfo's pipeline plan call site (PulsarTaskInfo.plan -> RoutineLoadJob.plan
        // with the assigned beId) under Config.enable_pipeline_routine_load.
        boolean saved = Config.enable_pipeline_routine_load;
        Config.enable_pipeline_routine_load = true;
        try {
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
            Table table = GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(db.getFullName(), "site_access_auto");
            PulsarRoutineLoadJob job = new PulsarRoutineLoadJob(101L, "pulsar_rl_job", db.getId(),
                    table.getId(), "pulsar://localhost:6650", "topic1", "sub1");

            String label = "pulsar_rl_label";
            long txnId = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().beginTransaction(
                    db.getId(), Lists.newArrayList(table.getId()), label, null,
                    new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, "localhost"),
                    TransactionState.LoadJobSourceType.ROUTINE_LOAD_TASK, job.getId(),
                    60, job.getComputeResource());

            PulsarTaskInfo task = new PulsarTaskInfo(UUIDUtil.genUUID(), job, 1000, 2000,
                    Arrays.asList("0"), Maps.newHashMap(), 3000);
            task.setBeId(10001L);
            Deencapsulation.setField(task, "txnId", txnId);
            Deencapsulation.setField(task, "label", label);

            TRoutineLoadTask t = task.createRoutineLoadTask();
            Assertions.assertNotNull(t.getParams());
            Assertions.assertTrue(t.getParams().is_pipeline);
        } finally {
            Config.enable_pipeline_routine_load = saved;
        }
    }
}
