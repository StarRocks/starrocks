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

package com.starrocks.statistic;

import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.listener.LoadJobStatsListener;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.DmlType;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.plan.PlanTestBase;
import com.starrocks.transaction.InsertOverwriteJobStats;
import com.starrocks.transaction.InsertTxnCommitAttachment;
import com.starrocks.transaction.PartitionCommitInfo;
import com.starrocks.transaction.TableCommitInfo;
import com.starrocks.transaction.TransactionState;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class MvRefreshStatisticsTriggerTest extends PlanTestBase {
    private static final String DB_NAME = "test_mv_refresh_statistics";
    private static final long MISSING_PARTITION_ID = -1L;

    private static Database db;
    private static OlapTable table;
    private static MaterializedView mv;
    private static CollectionRecorder recorder;

    // Holds every collection until release() so a test can tell a caller that waits from one that does not.
    private static class CollectionRecorder extends MockUp<StatisticExecutor> {
        private final CountDownLatch released = new CountDownLatch(1);
        private final BlockingQueue<StatisticsCollectJob> started = new LinkedBlockingQueue<>();

        @Mock
        public AnalyzeStatus collectStatistics(ConnectContext context, StatisticsCollectJob job, AnalyzeStatus status,
                                               boolean refreshAsync, boolean resetWarehouse) throws Exception {
            started.add(job);
            released.await();
            return status;
        }

        StatisticsCollectJob nextCollection() throws InterruptedException {
            return started.poll(10, TimeUnit.SECONDS);
        }

        void release() {
            released.countDown();
        }
    }

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        starRocksAssert.withDatabase(DB_NAME).useDatabase(DB_NAME);
        starRocksAssert.withTable("create table t (c1 int not null, c2 int not null) properties('replication_num'='1')");
        starRocksAssert.withMaterializedView("create materialized view mv refresh manual " +
                "properties('replication_num'='1') as select c1, c2 from t");
        db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        table = (OlapTable) db.getTable("t");
        mv = (MaterializedView) db.getTable("mv");
    }

    @AfterAll
    public static void afterClass() {
        PlanTestBase.afterClass();
    }

    @BeforeEach
    public void holdCollections() {
        new MockUp<GlobalStateMgr>() {
            @Mock
            public boolean isLeader() {
                return true;
            }

            @Mock
            public boolean isReady() {
                return true;
            }
        };
        recorder = new CollectionRecorder();
        AnalyzeMgr analyzeMgr = GlobalStateMgr.getCurrentState().getAnalyzeMgr();
        analyzeMgr.getAnalyzeStatusMap().clear();
        analyzeMgr.getBasicStatsMetaMap().clear();
    }

    @AfterEach
    public void releaseCollections() {
        recorder.release();
    }

    @Test
    public void incrementalRefreshDoesNotWaitForStatistics() throws Exception {
        recordStatistics(mv, "c1", "c2");

        CompletableFuture<Void> refresh = CompletableFuture.runAsync(() -> notifyLoaded(mv, DmlType.INSERT_INTO));

        refresh.get(10, TimeUnit.SECONDS);
        Assertions.assertEquals(List.of(partitionId(mv)), recorder.nextCollection().getCollectedPartitionIds());
    }

    @Test
    public void incrementalRefreshWaitsForTheFirstStatisticsOfTheView() throws Exception {
        assertWaitsForStatistics(mv, DmlType.INSERT_INTO);
    }

    @Test
    public void incrementalRefreshWaitsWhenOnlyLoadedRowsAreRecorded() throws Exception {
        recordStatistics(mv);

        assertWaitsForStatistics(mv, DmlType.INSERT_INTO);
    }

    @Test
    public void pctRefreshWaitsForStatistics() throws Exception {
        recordStatistics(mv, "c1", "c2");

        assertWaitsForStatistics(mv, DmlType.INSERT_OVERWRITE);
    }

    @ParameterizedTest
    @EnumSource(value = DmlType.class, names = {"INSERT_INTO", "INSERT_OVERWRITE"})
    public void insertIntoTableWaitsForStatistics(DmlType dmlType) throws Exception {
        recordStatistics(table, "c1", "c2");

        assertWaitsForStatistics(table, dmlType);
    }

    @Test
    public void skipsPartitionReplacedBeforeCollectionStarts() throws Exception {
        long sourcePartitionId = partitionId(mv);
        CompletableFuture<Long> droppedPartition = new CompletableFuture<>();
        new MockUp<AnalyzeMgr>() {
            @Mock
            public void recordDropPartition(long partitionId) {
                droppedPartition.complete(partitionId);
            }
        };

        LoadJobStatsListener.INSTANCE.onInsertOverwriteJobCommitFinish(db, mv,
                new InsertOverwriteJobStats(List.of(sourcePartitionId), List.of(MISSING_PARTITION_ID), 0, 1000));

        Assertions.assertEquals(sourcePartitionId, droppedPartition.get(10, TimeUnit.SECONDS));
        Assertions.assertTrue(recorder.started.isEmpty());
        Map<Long, AnalyzeStatus> statuses = GlobalStateMgr.getCurrentState().getAnalyzeMgr().getAnalyzeStatusMap();
        AnalyzeStatus status = statuses.values().iterator().next();
        Assertions.assertEquals(StatsConstants.ScheduleStatus.FAILED, status.getStatus());
        Assertions.assertNotNull(status.getEndTime());
        Assertions.assertTrue(status.getReason().contains("replaced or dropped"), status.getReason());
    }

    private static void assertWaitsForStatistics(OlapTable target, DmlType dmlType) throws Exception {
        CompletableFuture<Void> load = CompletableFuture.runAsync(() -> notifyLoaded(target, dmlType));

        Assertions.assertEquals(List.of(partitionId(target)), recorder.nextCollection().getCollectedPartitionIds());
        Assertions.assertThrows(TimeoutException.class, () -> load.get(3, TimeUnit.SECONDS));
        recorder.release();
        load.get(10, TimeUnit.SECONDS);
    }

    private static void recordStatistics(OlapTable target, String... analyzedColumns) {
        BasicStatsMeta meta = new BasicStatsMeta(db.getId(), target.getId(), List.of(), StatsConstants.AnalyzeType.SAMPLE,
                LocalDateTime.now(), Map.of(), 1000);
        for (String column : analyzedColumns) {
            meta.addColumnStatsMeta(new ColumnStatsMeta(column, StatsConstants.AnalyzeType.SAMPLE, LocalDateTime.now()));
        }
        GlobalStateMgr.getCurrentState().getAnalyzeMgr().getBasicStatsMetaMap().put(target.getId(), meta);
    }

    private static long partitionId(OlapTable target) {
        return target.getPartitions().iterator().next().getId();
    }

    private static void notifyLoaded(OlapTable target, DmlType dmlType) {
        if (dmlType == DmlType.INSERT_OVERWRITE) {
            LoadJobStatsListener.INSTANCE.onInsertOverwriteJobCommitFinish(db, target, new InsertOverwriteJobStats(
                    List.of(MISSING_PARTITION_ID), List.of(partitionId(target)), 0, 1000));
            return;
        }
        Partition partition = target.getPartitions().iterator().next();
        TransactionState transactionState = new TransactionState();
        TableCommitInfo commitInfo = new TableCommitInfo(target.getId());
        commitInfo.addPartitionCommitInfo(new PartitionCommitInfo(partition.getDefaultPhysicalPartition().getId(),
                Partition.PARTITION_INIT_VERSION + 1, 1));
        transactionState.putIdToTableCommitInfo(target.getId(), commitInfo);
        transactionState.setTxnCommitAttachment(new InsertTxnCommitAttachment(1000));
        LoadJobStatsListener.INSTANCE.onDMLStmtJobTransactionFinish(transactionState, db, target, dmlType);
    }
}
