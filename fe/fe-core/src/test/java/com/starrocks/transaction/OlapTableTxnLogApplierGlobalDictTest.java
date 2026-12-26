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

package com.starrocks.transaction;

import com.github.benmanes.caffeine.cache.AsyncLoadingCache;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.RandomDistributionInfo;
import com.starrocks.catalog.SinglePartitionInfo;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.optimizer.base.ColumnIdentifier;
import com.starrocks.sql.optimizer.statistics.CacheDictManager;
import com.starrocks.sql.optimizer.statistics.ColumnDict;
import com.starrocks.sql.optimizer.statistics.IDictManager;
import com.starrocks.type.VarcharType;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

// A cached dict is safe only while every load that became visible since it was collected was checked against it.
// On a shared-nothing table a partition's visible version time is its load's commit time, and loads can become
// visible out of commit order, so the planner's version check alone does not enforce that.
public class OlapTableTxnLogApplierGlobalDictTest {
    private static final long DB_ID = 30201L;
    private static final long TABLE_ID = 30202L;
    private static final long P1 = 30203L;
    private static final long P2 = 30205L;

    private Database db;
    private OlapTable table;
    private Column c1;
    private CacheDictManager manager;
    private MockedStatic<IDictManager> mockedDictManager;
    private long nextTxnId = 1;

    @BeforeEach
    public void setUp() throws Exception {
        UtFrameUtils.setUpForPersistTest();
        ConnectContext context = UtFrameUtils.createDefaultCtx();
        context.setThreadLocalInfo();
        db = new Database(DB_ID, "out_of_order_publish_db");
        GlobalStateMgr.getCurrentState().getLocalMetastore().unprotectCreateDb(db);
        c1 = new Column("c1", VarcharType.VARCHAR);
        RandomDistributionInfo distributionInfo = new RandomDistributionInfo(1);
        table = new OlapTable(TABLE_ID, "out_of_order_publish_t", List.of(c1), KeysType.DUP_KEYS,
                new SinglePartitionInfo(), distributionInfo);
        db.registerTableUnlocked(table);
        table.maySetDatabaseId(db.getId());
        table.addPartition(new Partition(P1, P1 + 1, "p1",
                new MaterializedIndex(P1 + 2, MaterializedIndex.IndexState.NORMAL), distributionInfo));
        table.addPartition(new Partition(P2, P2 + 1, "p2",
                new MaterializedIndex(P2 + 2, MaterializedIndex.IndexState.NORMAL), distributionInfo));

        manager = new CacheDictManager();
        mockedDictManager = Mockito.mockStatic(IDictManager.class);
        mockedDictManager.when(IDictManager::getInstance).thenReturn(manager);
    }

    @AfterEach
    public void tearDown() {
        mockedDictManager.close();
        UtFrameUtils.tearDownForPersisTest();
    }

    private PhysicalPartition physicalPartition(long partitionId) {
        return table.getPartition(partitionId).getDefaultPhysicalPartition();
    }

    // One load into the partition, committed at commitTime. A load checked against the dict collected at
    // dictCollectedVersion reports the column valid; null means it reported nothing for it, as a partial update
    // that leaves the column out does.
    private TableCommitInfo load(long partitionId, long commitTime, Long dictCollectedVersion) {
        PhysicalPartition partition = physicalPartition(partitionId);
        PartitionCommitInfo partitionCommitInfo = dictCollectedVersion == null
                ? new PartitionCommitInfo(partition.getId(), partition.getVisibleVersion() + 1, commitTime)
                : new PartitionCommitInfo(partition.getId(), partition.getVisibleVersion() + 1, commitTime,
                        List.of(), List.of(c1.getColumnId()), List.of(dictCollectedVersion));
        TableCommitInfo tableCommitInfo = new TableCommitInfo(TABLE_ID);
        tableCommitInfo.addPartitionCommitInfo(partitionCommitInfo);
        return tableCommitInfo;
    }

    // Makes the load visible on this FE, as the leader does at publish.
    private void publish(long partitionId, long commitTime, Long dictCollectedVersion) {
        TransactionState state = new TransactionState(DB_ID, Lists.newArrayList(TABLE_ID), nextTxnId++, "label",
                null, TransactionState.LoadJobSourceType.BACKEND_STREAMING, null, 0, 60_000);
        state.setTransactionStatus(TransactionStatus.VISIBLE);
        new OlapTableTxnLogApplier(table).applyVisibleLog(state, load(partitionId, commitTime, dictCollectedVersion),
                db);
    }

    private void publish(long partitionId, long commitTime) {
        publish(partitionId, commitTime, null);
    }

    private AsyncLoadingCache<ColumnIdentifier, Optional<ColumnDict>> cache() {
        return Deencapsulation.getField(manager, "dictStatistics");
    }

    private ColumnIdentifier column() {
        return new ColumnIdentifier(TABLE_ID, c1.getColumnId());
    }

    // The dict collected when the table's version time was versionTime.
    private void cacheDictCollectedAt(long versionTime) {
        cache().put(column(), CompletableFuture.completedFuture(Optional.of(
                new ColumnDict(ImmutableMap.of(ByteBuffer.wrap("a".getBytes(StandardCharsets.UTF_8)), 1),
                        versionTime))));
    }

    // What the planner decides, without starting a collection when no dict is cached.
    private boolean plannerAcceptsTheDict() {
        return cache().asMap().containsKey(column())
                && manager.hasGlobalDict(table, c1.getColumnId(), table.getGlobalDictVersionTime());
    }

    @Test
    public void testAnUncheckedLoadFollowedByACheckedOneDoesNotRevalidateTheDict() {
        publish(P1, 1000L);
        cacheDictCollectedAt(1000L);

        // L1 is a partial update that leaves the column out, so it reports nothing; L2 was checked against it and
        // reports it valid. L2 must not give the dict a version that covers L1, whose values it lacks.
        publish(P2, 2000L);
        publish(P1, 3000L, 1000L);
        Assertions.assertFalse(plannerAcceptsTheDict());
    }

    @Test
    public void testALoadCheckedAgainstTheDictKeepsIt() {
        publish(P1, 1000L);
        cacheDictCollectedAt(1000L);

        publish(P2, 2000L, 1000L);
        Assertions.assertTrue(plannerAcceptsTheDict());
        Assertions.assertEquals(2000L, cache().synchronous().getIfPresent(column()).get().getVersion());
    }

    @Test
    public void testAnOutOfOrderLoadNotCheckedAgainstTheDictDropsIt() {
        // L2 into p2, committed at 2000, becomes visible first; the dict is collected at version 2000 without L1.
        publish(P2, 2000L);
        cacheDictCollectedAt(table.getGlobalDictVersionTime());

        // L1 into p1, committed earlier at 1000, becomes visible now. The table's version time stays 2000, so the
        // planner's version check alone would keep accepting the dict.
        publish(P1, 1000L);
        Assertions.assertEquals(2000L, table.getGlobalDictVersionTime());
        Assertions.assertFalse(cache().asMap().containsKey(column()));
    }

    @Test
    public void testAnOutOfOrderLoadCheckedAgainstTheDictDoesNotMoveItsVersionBack() {
        publish(P1, 1000L);
        cacheDictCollectedAt(1000L);

        // L1 (committed at 1500) and L2 (2000) were both checked against the dict; L2 becomes visible first.
        publish(P2, 2000L, 1000L);
        publish(P1, 1500L, 1000L);
        Assertions.assertEquals(2000L, cache().synchronous().getIfPresent(column()).get().getVersion());
        Assertions.assertTrue(plannerAcceptsTheDict());
    }

    @Test
    public void testACollectionRunningWhenALoadBecomesVisibleFinishesButIsNotUsed() {
        publish(P2, 2000L);
        // It may or may not have read the load, whichever order the loads became visible in.
        assertARunningCollectionIsNotUsed(() -> publish(P1, 3000L));
        assertARunningCollectionIsNotUsed(() -> publish(P1, 1000L));
    }

    private void assertARunningCollectionIsNotUsed(Runnable publishALoad) {
        CompletableFuture<Optional<ColumnDict>> running = new CompletableFuture<>();
        cache().put(column(), running);
        publishALoad.run();

        // The entry stays while the collection runs, so a planner lookup does not start a second one.
        CompletableFuture<Optional<ColumnDict>> entry = cache().getIfPresent(column());
        Assertions.assertNotNull(entry);
        Assertions.assertFalse(entry.isDone());
        Assertions.assertFalse(plannerAcceptsTheDict());
        Assertions.assertSame(entry, cache().getIfPresent(column()));

        // Its result is not used, even with a version the planner would accept.
        running.complete(Optional.of(new ColumnDict(
                ImmutableMap.of(ByteBuffer.wrap("a".getBytes(StandardCharsets.UTF_8)), 1),
                table.getGlobalDictVersionTime())));
        Assertions.assertFalse(plannerAcceptsTheDict());
        cache().synchronous().invalidate(column());
    }

    @Test
    public void testAFollowerReplayingAnOutOfOrderLoadDropsItsOwnDict() throws Exception {
        // Every FE collects its own dicts; a follower or observer applies a load when it replays the VISIBLE record,
        // in the leader's visibility order, through the same applier.
        GlobalTransactionMgr transactionMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
        transactionMgr.addDatabaseTransactionMgr(DB_ID);
        replayPublish(transactionMgr, P2, 2000L);
        cacheDictCollectedAt(table.getGlobalDictVersionTime());

        replayPublish(transactionMgr, P1, 1000L);
        Assertions.assertEquals(PhysicalPartition.PARTITION_INIT_VERSION + 1, physicalPartition(P1).getVisibleVersion());
        Assertions.assertFalse(cache().asMap().containsKey(column()));
    }

    private void replayPublish(GlobalTransactionMgr transactionMgr, long partitionId, long commitTime) {
        long txnId = nextTxnId++;
        TransactionState state = new TransactionState(DB_ID, Lists.newArrayList(TABLE_ID), txnId, "label-" + txnId,
                null, TransactionState.LoadJobSourceType.BACKEND_STREAMING, null, 0, 60_000);
        state.setTransactionStatus(TransactionStatus.VISIBLE);
        state.setFinishTime(System.currentTimeMillis());
        state.putIdToTableCommitInfo(TABLE_ID, load(partitionId, commitTime, null));
        transactionMgr.replayUpsertTransactionState(state);
    }

    @Test
    public void testOtherTablesKeepTheirDicts() {
        publish(P2, 2000L);
        ColumnIdentifier otherTable = new ColumnIdentifier(TABLE_ID + 100, c1.getColumnId());
        cache().put(otherTable, CompletableFuture.completedFuture(Optional.of(
                new ColumnDict(ImmutableMap.of(ByteBuffer.wrap("a".getBytes(StandardCharsets.UTF_8)), 1), 2000L))));

        publish(P1, 1000L);
        Assertions.assertTrue(cache().asMap().containsKey(otherTable));
    }
}
