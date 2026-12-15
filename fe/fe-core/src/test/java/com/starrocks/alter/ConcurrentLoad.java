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

package com.starrocks.alter;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.Tablet;
import com.starrocks.common.Config;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.common.util.concurrent.lock.AutoCloseableLock;
import com.starrocks.common.util.concurrent.lock.LockTimeoutException;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.planner.DescriptorTable;
import com.starrocks.planner.OlapTableSink;
import com.starrocks.planner.SlotDescriptor;
import com.starrocks.planner.TupleDescriptor;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.txn.BeginStmt;
import com.starrocks.sql.ast.txn.CommitStmt;
import com.starrocks.sql.ast.txn.RollbackStmt;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.thrift.TOlapTableIndexSchema;
import com.starrocks.thrift.TOlapTableIndexTablets;
import com.starrocks.thrift.TOlapTablePartition;
import com.starrocks.thrift.TOlapTablePartitionParam;
import com.starrocks.thrift.TOlapTableSchemaParam;
import com.starrocks.transaction.ExplicitTxnState;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.PartitionCommitInfo;
import com.starrocks.transaction.PublishVersionDaemon;
import com.starrocks.transaction.TabletCommitInfo;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.TransactionStmtExecutor;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * A load that commits on a table while an alter or reshard job on that table is under way, as a stream load
 * would. It writes every tablet of every index, so it also writes a shadow index the job has already exposed.
 */
public class ConcurrentLoad {
    /**
     * Keeps the publish daemon from publishing loads for the rest of the test, so that a committed load
     * becomes visible exactly when the test calls {@link #makeVisible}.
     */
    public static void holdPublishDaemon() {
        new MockUp<PublishVersionDaemon>() {
            @Mock
            public void runAfterLeaseValid() {
            }
        };
    }

    /**
     * Begins a load and commits it on every tablet of the table, holding the table WRITE lock as a load does.
     */
    public static TransactionState commit(Database db, OlapTable table) throws Exception {
        return commit(db, table, begin(db, table));
    }

    /**
     * Begins a load on the table without committing it, and returns its transaction id.
     */
    public static long begin(Database db, OlapTable table) throws Exception {
        return GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().beginTransaction(db.getId(),
                List.of(table.getId()), "load_" + UUIDUtil.genUUID(),
                new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, "localfe"),
                TransactionState.LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
    }

    /**
     * Begins a two-phase load and prepares it on every tablet of the table, as the stream load transaction interface
     * does (begin, load, prepare), and returns its transaction id. The load stays PREPARED until the test commits or
     * rolls it back.
     */
    public static long prepare(Database db, OlapTable table) throws Exception {
        long txnId = begin(db, table);
        GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().prepareTransaction(db.getId(), txnId,
                Config.prepared_transaction_default_timeout_second * 1000L, commitInfos(table), new ArrayList<>(),
                null);
        return txnId;
    }

    /**
     * Commits a begun load on every tablet of the table, holding the table WRITE lock as a load does.
     */
    public static TransactionState commit(Database db, OlapTable table, long txnId) throws Exception {
        GlobalTransactionMgr txnMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
        Locker locker = new Locker();
        locker.lockTablesWithIntensiveDbLock(db.getId(), List.of(table.getId()), LockType.WRITE);
        try {
            txnMgr.commitTransaction(db.getId(), txnId, commitInfos(table), new ArrayList<>(), null);
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), List.of(table.getId()), LockType.WRITE);
        }
        return txnMgr.getTransactionState(db.getId(), txnId);
    }

    /**
     * Tries to commit a begun load, waiting at most lockTimeoutMs for the table WRITE lock as INSERT does, and
     * leaves the load uncommitted if the lock does not come free in time. It commits from a thread of its own,
     * as another session would: the lock is reentrant, so the thread that holds it would always get in.
     */
    public static void tryCommit(Database db, OlapTable table, long txnId, long lockTimeoutMs) {
        CompletableFuture.runAsync(() -> {
            try {
                GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().retryCommitOnRateLimitExceeded(db,
                        txnId, commitInfos(table), new ArrayList<>(), null, lockTimeoutMs);
            } catch (LockTimeoutException e) {
                // Left uncommitted; the caller asserts on the load's state.
            } catch (StarRocksException e) {
                throw new CompletionException(e);
            }
        }).join();
    }

    /**
     * Finishes a committed load at its own version, as its successful publish would.
     */
    public static void makeVisible(Database db, TransactionState load) throws Exception {
        GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                .finishTransaction(db.getId(), load.getTransactionId(), null);
    }

    /**
     * Makes a committed load visible the way the publish daemon does once its publish has finished: only when every
     * partition it committed has reached the version right below the load's, which the daemon checks under the table
     * READ lock. Waits at most lockTimeoutMs for that lock and leaves the load committed if it does not come free in
     * time. Runs on a thread of its own, as the daemon does: the lock is reentrant, so the thread that holds it would
     * always get in. Returns whether it made the load visible.
     */
    public static boolean tryMakeVisible(Database db, OlapTable table, TransactionState load, long lockTimeoutMs) {
        return CompletableFuture.supplyAsync(() -> {
            Locker locker = new Locker();
            if (!locker.tryLockTablesWithIntensiveDbLock(db.getId(), List.of(table.getId()), LockType.READ,
                    lockTimeoutMs, TimeUnit.MILLISECONDS)) {
                return false;
            }
            try {
                for (PartitionCommitInfo commitInfo : load.getTableCommitInfo(table.getId())
                        .getIdToPartitionCommitInfo().values()) {
                    PhysicalPartition partition = table.getPhysicalPartition(commitInfo.getPhysicalPartitionId());
                    if (partition.getVisibleVersion() + 1 != commitInfo.getVersion()) {
                        return false;
                    }
                }
            } finally {
                locker.unLockTablesWithIntensiveDbLock(db.getId(), List.of(table.getId()), LockType.READ);
            }
            try {
                makeVisible(db, load);
            } catch (Exception e) {
                throw new CompletionException(e);
            }
            return true;
        }).join();
    }

    /**
     * The version the load committed in the given physical partition.
     */
    public static long versionIn(TransactionState load, OlapTable table, long physicalPartitionId) {
        return load.getTableCommitInfo(table.getId()).getPartitionCommitInfo(physicalPartitionId).getVersion();
    }

    /**
     * Plans the sink parameters a load on the table would get now and checks them the way the compute node does
     * (OlapTablePartitionParam::init): every partition lists exactly the indexes the schema lists, or the load is
     * rejected with "number of partition's index is not equal with schema's".
     */
    public static void assertSinkIndexesMatch(Database db, OlapTable table) throws Exception {
        try (AutoCloseableLock ignore = new AutoCloseableLock(db.getId(), List.of(table.getId()), LockType.READ)) {
            DescriptorTable descTable = new DescriptorTable();
            TupleDescriptor tuple = descTable.createTupleDescriptor();
            for (Column column : table.getFullSchema()) {
                SlotDescriptor slot = descTable.addSlotDescriptor(tuple);
                slot.setIsMaterialized(true);
                slot.setColumn(column);
                slot.setIsNullable(column.isAllowNull());
            }
            descTable.computeMemLayout();

            TOlapTableSchemaParam schema = OlapTableSink.createSchema(db.getId(), table, tuple, null);
            TOlapTablePartitionParam partitions = OlapTableSink.createPartition(
                    db.getId(), table, tuple, false, 0, table.getAllPartitionIds(), null, null);

            List<Long> schemaIndexIds = schema.getIndexes().stream()
                    .map(TOlapTableIndexSchema::getId).sorted().collect(Collectors.toList());
            for (TOlapTablePartition partition : partitions.getPartitions()) {
                List<Long> partitionIndexIds = partition.getIndexes().stream()
                        .map(TOlapTableIndexTablets::getIndex_id).sorted().collect(Collectors.toList());
                Assertions.assertEquals(schemaIndexIds, partitionIndexIds,
                        "a load would be rejected: partition " + partition.getId() + " lists other indexes than the schema");
            }
        }
    }

    /**
     * Begins an explicit transaction in a session of its own, as BEGIN WITH LABEL does: the transaction draws its id
     * now and writes no table yet. Returns the session; {@link ConnectContext#getTxnId()} is the transaction's id.
     */
    public static ConnectContext beginExplicit(String label) {
        ConnectContext session = new ConnectContext();
        session.setGlobalStateMgr(GlobalStateMgr.getCurrentState());
        session.setExecutionId(UUIDUtil.genTUniqueId());
        TransactionStmtExecutor.beginStmt(session, new BeginStmt(NodePosition.ZERO, label));
        Assertions.assertFalse(session.getState().isError(), session.getState().getErrorMessage());
        Assertions.assertNotEquals(0, session.getTxnId());
        return session;
    }

    /**
     * Does what an INSERT into the table does inside the session's explicit transaction: registers the transaction
     * with the database, adds the table to its table list, and records a load that COMMIT commits on every tablet of
     * the table.
     */
    public static void loadExplicit(ConnectContext session, Database db, OlapTable table) throws StarRocksException {
        GlobalTransactionMgr txnMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
        txnMgr.registerExplicitTransactionState(session.getTxnId(), db.getId(), List.of(table.getId()));
        ExplicitTxnState explicitTxnState =
                txnMgr.activateExplicitTransactionTable(session.getTxnId(), db.getId(), table.getId());
        ExplicitTxnState.ExplicitTxnStateItem item = new ExplicitTxnState.ExplicitTxnStateItem();
        item.setTabletCommitInfos(commitInfos(table));
        item.setTabletFailInfos(new ArrayList<>());
        item.setLoadId(UUIDUtil.genTUniqueId());
        explicitTxnState.addTransactionItem(item);
    }

    /**
     * Commits the session's explicit transaction as COMMIT does.
     */
    public static void commitExplicit(ConnectContext session) {
        TransactionStmtExecutor.commitStmt(session, new CommitStmt(NodePosition.ZERO));
        Assertions.assertFalse(session.getState().isError(), session.getState().getErrorMessage());
    }

    /**
     * Rolls the session's explicit transaction back as ROLLBACK does, unless it has already ended.
     */
    public static void rollbackExplicit(ConnectContext session) {
        if (session.getTxnId() != 0) {
            TransactionStmtExecutor.rollbackStmt(session, new RollbackStmt(NodePosition.ZERO));
        }
    }

    private static List<TabletCommitInfo> commitInfos(OlapTable table) {
        long backendId = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackendIds().get(0);
        List<TabletCommitInfo> commitInfos = new ArrayList<>();
        for (PhysicalPartition partition : table.getAllPhysicalPartitions()) {
            for (MaterializedIndex index : partition.getLatestMaterializedIndices(MaterializedIndex.IndexExtState.ALL)) {
                for (Tablet tablet : index.getTablets()) {
                    commitInfos.add(new TabletCommitInfo(tablet.getId(), backendId));
                }
            }
        }
        return commitInfos;
    }
}
