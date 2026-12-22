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

// On a shared-nothing table a partition's visible version time is its load's commit time, and loads can become
// visible out of commit order. A dict collected before such a load was visible must not outlive it.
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

    // Makes one load into the partition visible, with the version time (the commit time) it was committed at.
    private void publish(long partitionId, long commitTime) {
        PhysicalPartition partition = physicalPartition(partitionId);
        TransactionState state = new TransactionState(DB_ID, Lists.newArrayList(TABLE_ID), nextTxnId++, "label",
                null, TransactionState.LoadJobSourceType.BACKEND_STREAMING, null, 0, 60_000);
        state.setTransactionStatus(TransactionStatus.VISIBLE);
        PartitionCommitInfo partitionCommitInfo =
                new PartitionCommitInfo(partition.getId(), partition.getVisibleVersion() + 1, commitTime);
        TableCommitInfo tableCommitInfo = new TableCommitInfo(TABLE_ID);
        tableCommitInfo.addPartitionCommitInfo(partitionCommitInfo);
        new OlapTableTxnLogApplier(table).applyVisibleLog(state, tableCommitInfo, db);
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

    @Test
    public void testALoadVisibleAfterTheDictWasCollectedDropsIt() {
        // L2 into p2, committed at 2000, becomes visible first; the dict is collected at version 2000 without L1.
        publish(P2, 2000L);
        Assertions.assertEquals(2000L, table.getGlobalDictVersionTime());
        cacheDictCollectedAt(table.getGlobalDictVersionTime());

        // L1 into p1, committed earlier at 1000, becomes visible now. The table's version time stays 2000, so the
        // planner's version check would keep accepting the dict.
        publish(P1, 1000L);
        Assertions.assertEquals(2000L, table.getGlobalDictVersionTime());
        Assertions.assertFalse(cache().asMap().containsKey(column()));
    }

    @Test
    public void testALoadCommittedAtTheDictVersionDropsIt() {
        publish(P2, 2000L);
        cacheDictCollectedAt(2000L);

        // Committed in the same millisecond as the load the dict saw: the version check cannot tell them apart.
        publish(P1, 2000L);
        Assertions.assertFalse(cache().asMap().containsKey(column()));
    }

    @Test
    public void testLoadsVisibleInCommitOrderKeepTheDict() {
        publish(P2, 2000L);
        cacheDictCollectedAt(2000L);

        // A later load is caught by the planner's version check, as before: it is not dropped here.
        publish(P1, 3000L);
        Assertions.assertTrue(cache().asMap().containsKey(column()));
        Assertions.assertFalse(manager.hasGlobalDict(table, c1.getColumnId(), table.getGlobalDictVersionTime()));
    }

    @Test
    public void testACollectionRunningWhenAnOutOfOrderLoadBecomesVisibleIsDropped() {
        publish(P2, 2000L);
        // Its version is only known once it completes, and the table already holds a load committed after L1.
        cache().put(column(), new CompletableFuture<>());

        publish(P1, 1000L);
        Assertions.assertFalse(cache().asMap().containsKey(column()));
    }

    @Test
    public void testACollectionRunningWhenALaterLoadBecomesVisibleIsKept() {
        publish(P2, 2000L);
        // It started at version 2000 at the latest, older than the load: the version check refuses it later.
        CompletableFuture<Optional<ColumnDict>> running = new CompletableFuture<>();
        cache().put(column(), running);

        publish(P1, 3000L);
        Assertions.assertSame(running, cache().getIfPresent(column()));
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
        PhysicalPartition partition = physicalPartition(partitionId);
        long txnId = nextTxnId++;
        TransactionState state = new TransactionState(DB_ID, Lists.newArrayList(TABLE_ID), txnId, "label-" + txnId,
                null, TransactionState.LoadJobSourceType.BACKEND_STREAMING, null, 0, 60_000);
        state.setTransactionStatus(TransactionStatus.VISIBLE);
        state.setFinishTime(System.currentTimeMillis());
        TableCommitInfo tableCommitInfo = new TableCommitInfo(TABLE_ID);
        tableCommitInfo.addPartitionCommitInfo(
                new PartitionCommitInfo(partition.getId(), partition.getVisibleVersion() + 1, commitTime));
        state.putIdToTableCommitInfo(TABLE_ID, tableCommitInfo);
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
