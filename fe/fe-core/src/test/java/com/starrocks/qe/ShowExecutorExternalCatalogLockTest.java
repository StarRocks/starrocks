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

package com.starrocks.qe;

import com.google.common.util.concurrent.Uninterruptibles;
import com.starrocks.catalog.Database;
import com.starrocks.common.util.concurrent.lock.LockInfo;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.connector.MockedMetadataMgr;
import com.starrocks.connector.hive.MockedHiveMetadata;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.ShowStmt;
import com.starrocks.sql.plan.ConnectorPlanTestBase;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * SHOW TABLES / SHOW MATERIALIZED VIEWS must not lock an external-catalog database. Its id is minted by the
 * connector (MockedHiveMetadata mirrors the real HiveMetastoreApiConverter.toDatabase by handing out a fresh id
 * per call), so the lock protects nothing and can collide with an unrelated real id.
 * <p>
 * Detection works by making the mocked hive database report a *chosen* id and parking a WRITE lock on that id:
 * if the executor still locks the external database, the statement blocks forever. testDetectorSeesARealLock is
 * the control that proves the harness can actually observe a lock being taken.
 */
public class ShowExecutorExternalCatalogLockTest extends ConnectorPlanTestBase {

    private static final long COLLIDING_DB_ID = 987654321L;

    /** Mirrors MockedHiveMetadata except that the database id is fixed, so the test can contend on it. */
    private static class FixedIdHiveMetadata extends MockedHiveMetadata {
        @Override
        public Database getDb(ConnectContext context, String dbName) {
            return new Database(COLLIDING_DB_ID, dbName);
        }
    }

    @AfterEach
    public void restoreHiveMetadata() {
        MockedMetadataMgr metadataMgr = (MockedMetadataMgr) GlobalStateMgr.getCurrentState().getMetadataMgr();
        metadataMgr.registerMockedMetadata(MockedHiveMetadata.MOCKED_HIVE_CATALOG_NAME, new MockedHiveMetadata());
    }

    private static void useFixedIdHiveMetadata() {
        MockedMetadataMgr metadataMgr = (MockedMetadataMgr) GlobalStateMgr.getCurrentState().getMetadataMgr();
        metadataMgr.registerMockedMetadata(MockedHiveMetadata.MOCKED_HIVE_CATALOG_NAME, new FixedIdHiveMetadata());
    }

    /** Shared by SHOW and DESC. Each invocation owns one worker and one DB WRITE lock. */
    public static final class DbWriteLockProbe implements AutoCloseable {
        private final CountDownLatch done = new CountDownLatch(1);
        private final Thread worker;
        private Throwable failure;

        private DbWriteLockProbe(Executable operation) {
            worker = new Thread(() -> {
                try {
                    operation.execute();
                } catch (Throwable t) {
                    failure = t;
                } finally {
                    done.countDown();
                }
            });
        }

        /** Returns true for successful completion under WRITE, false only for an observed wait behind it. */
        public static boolean completesWhileLocked(long dbId, Executable operation) throws InterruptedException {
            try (DbWriteLockProbe probe = new DbWriteLockProbe(operation)) {
                Locker holder = new Locker();
                holder.lockDatabase(dbId, LockType.WRITE);
                try {
                    return probe.observe(dbId, holder);
                } finally {
                    holder.unLockDatabase(dbId, LockType.WRITE);
                }
            }
        }

        private boolean observe(long dbId, Locker holder) throws InterruptedException {
            worker.start();
            long remaining = TimeUnit.SECONDS.toNanos(3);
            long deadline = System.nanoTime() + remaining;
            while (remaining > 0) {
                // Poll the queue only if completion hasn't already settled the result.
                long interval = Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(10));
                boolean completed = done.await(interval, TimeUnit.NANOSECONDS);
                if (deadline - System.nanoTime() <= 0) {
                    break;
                }
                if (completed) {
                    return true;
                }
                boolean queued = isQueuedBehind(dbId, holder);
                remaining = deadline - System.nanoTime();
                if (queued && remaining > 0) {
                    Assertions.assertEquals(1L, done.getCount(), "Queued worker completed before WRITE was released");
                    return false;
                }
            }
            throw new AssertionError("No completion or matching WRITE lock wait observed within 3s for database " + dbId);
        }

        private boolean isQueuedBehind(long dbId, Locker holder) {
            // Owners and waiters for a resource are copied under the same lock-table mutex.
            for (LockInfo lock : GlobalStateMgr.getCurrentState().getLockManager().dumpLockManager()) {
                if (lock.getRid() == dbId && lock.getOwners().stream().anyMatch(owner ->
                        owner.getLocker() == holder && owner.getLockType() == LockType.WRITE)) {
                    return lock.getWaiters().stream().anyMatch(waiter -> waiter.getLocker().getLockerThread() == worker);
                }
            }
            return false;
        }

        @Override
        public void close() throws InterruptedException {
            // Always release WRITE before joining, even when observation was interrupted or timed out.
            Uninterruptibles.joinUninterruptibly(worker, 20, TimeUnit.SECONDS);
            Assertions.assertFalse(worker.isAlive(), "Worker did not exit after releasing the DB WRITE lock");
            if (failure != null) {
                throw new RuntimeException(failure);
            }
            if (Thread.interrupted()) {
                throw new InterruptedException("Interrupted while joining the database lock probe worker");
            }
        }
    }

    private static boolean completesWhileDbIsWriteLocked(String sql, long contendedDbId) throws Exception {
        // Parse and analyze before taking the lock, so the measurement covers ShowExecutor.execute only.
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ShowStmt stmt = (ShowStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        return DbWriteLockProbe.completesWhileLocked(contendedDbId, () -> {
            try {
                ctx.setThreadLocalInfo();
                ShowExecutor.execute(stmt, ctx);
            } finally {
                ConnectContext.remove();
            }
        });
    }

    /**
     * Control: the same harness pointed at a genuine internal database must observe the lock. Without this,
     * the two tests below would pass even if the detector were blind.
     */
    @Test
    public void testDetectorSeesARealLock() throws Exception {
        long internalDbId = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test").getId();
        Assertions.assertFalse(completesWhileDbIsWriteLocked("show tables from test", internalDbId),
                "SHOW TABLES on an internal database must still block behind a DB WRITE lock");
    }

    @Test
    public void testShowTablesFromExternalCatalogTakesNoLock() throws Exception {
        useFixedIdHiveMetadata();
        Assertions.assertTrue(completesWhileDbIsWriteLocked("show tables from hive0.tpch", COLLIDING_DB_ID),
                "SHOW TABLES on an external catalog must not lock the connector-minted database id");
    }

    @Test
    public void testShowMaterializedViewsFromExternalCatalogTakesNoLock() throws Exception {
        useFixedIdHiveMetadata();
        Assertions.assertTrue(
                completesWhileDbIsWriteLocked("show materialized views from hive0.tpch", COLLIDING_DB_ID),
                "SHOW MATERIALIZED VIEWS on an external catalog must not lock the connector-minted database id");
    }

    /**
     * The local-metastore walk is skipped entirely for an external catalog, so a connector-minted id that
     * happens to equal a real internal database id cannot make the statement enumerate that database's tables
     * without holding its lock. COLLIDING_DB_ID is pointed at the internal "test" database to force exactly
     * that collision.
     */
    @Test
    public void testShowMaterializedViewsFromExternalCatalogDoesNotWalkACollidingLocalDb() throws Exception {
        // The internal database must actually contain an MV, otherwise the walk returns nothing either way
        // and the assertion below would hold vacuously.
        starRocksAssert.useDatabase("test").withMaterializedView(
                "CREATE MATERIALIZED VIEW test.collision_probe_mv " +
                        "DISTRIBUTED BY HASH(`v1`) BUCKETS 3 " +
                        "REFRESH DEFERRED MANUAL " +
                        "PROPERTIES ('replication_num' = '1') " +
                        "AS SELECT v1, v2 FROM test.t0;");
        try {
            long internalDbId = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test").getId();
            // Sanity: the same statement against the internal database does list it.
            ConnectContext internalCtx = UtFrameUtils.createDefaultCtx();
            ShowStmt internalStmt = (ShowStmt) UtFrameUtils.parseStmtWithNewParser(
                    "show materialized views from test", internalCtx);
            Assertions.assertFalse(ShowExecutor.execute(internalStmt, internalCtx).getResultRows().isEmpty());

            MockedMetadataMgr metadataMgr = (MockedMetadataMgr) GlobalStateMgr.getCurrentState().getMetadataMgr();
            metadataMgr.registerMockedMetadata(MockedHiveMetadata.MOCKED_HIVE_CATALOG_NAME,
                    new MockedHiveMetadata() {
                        @Override
                        public Database getDb(ConnectContext context, String dbName) {
                            return new Database(internalDbId, dbName);
                        }
                    });

            ConnectContext ctx = UtFrameUtils.createDefaultCtx();
            ShowStmt stmt = (ShowStmt) UtFrameUtils.parseStmtWithNewParser(
                    "show materialized views from hive0.tpch", ctx);
            Assertions.assertTrue(ShowExecutor.execute(stmt, ctx).getResultRows().isEmpty(),
                    "an external catalog must not enumerate the internal database its id collides with");
        } finally {
            starRocksAssert.dropMaterializedView("collision_probe_mv");
        }
    }

    /**
     * SHOW COLUMNS / SHOW INDEX resolve through MetadataMgr and then lock {@code db.getId()} plus
     * {@code table.getId()}. For an external catalog both are connector-minted, so the intention lock on the
     * database is taken on an id the FE does not own. A connector table id is a large positive number
     * (ConnectorTableId offsets by 100_000_000), so the lock-target validator's placeholder check cannot see
     * this one -- the call site has to decline the lock itself.
     */
    @Test
    public void testShowColumnsFromExternalCatalogTakesNoLock() throws Exception {
        useFixedIdHiveMetadata();
        Assertions.assertTrue(
                completesWhileDbIsWriteLocked("show columns from hive0.tpch.customer", COLLIDING_DB_ID),
                "SHOW COLUMNS on an external catalog must not lock the connector-minted database id");
    }

    @Test
    public void testShowIndexFromExternalCatalogTakesNoLock() throws Exception {
        useFixedIdHiveMetadata();
        Assertions.assertTrue(
                completesWhileDbIsWriteLocked("show index from hive0.tpch.customer", COLLIDING_DB_ID),
                "SHOW INDEX on an external catalog must not lock the connector-minted database id");
    }

    /**
     * The other half of the contract: an internal table keeps the lock it always had. Without this, declining
     * the lock for everything would pass the two tests above.
     */
    @Test
    public void testShowColumnsOnInternalTableStillLocks() throws Exception {
        long internalDbId = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test").getId();
        Assertions.assertFalse(completesWhileDbIsWriteLocked("show columns from test.t0", internalDbId),
                "SHOW COLUMNS on an internal table must still block behind a DB WRITE lock");
    }

    @Test
    public void testShowColumnsAndIndexStillWorkForBothCatalogKinds() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();

        ShowStmt internal = (ShowStmt) UtFrameUtils.parseStmtWithNewParser("show columns from test.t0", ctx);
        Assertions.assertFalse(ShowExecutor.execute(internal, ctx).getResultRows().isEmpty());

        ShowStmt external =
                (ShowStmt) UtFrameUtils.parseStmtWithNewParser("show columns from hive0.tpch.customer", ctx);
        Assertions.assertFalse(ShowExecutor.execute(external, ctx).getResultRows().isEmpty());

        // SHOW INDEX only ever returns rows for an OlapTable; the point here is that it does not throw.
        ShowStmt externalIndex =
                (ShowStmt) UtFrameUtils.parseStmtWithNewParser("show index from hive0.tpch.customer", ctx);
        Assertions.assertTrue(ShowExecutor.execute(externalIndex, ctx).getResultRows().isEmpty());
    }

    @Test
    public void testShowTablesStillWorksForBothCatalogKinds() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();

        ShowStmt internal = (ShowStmt) UtFrameUtils.parseStmtWithNewParser("show tables from test", ctx);
        Assertions.assertFalse(ShowExecutor.execute(internal, ctx).getResultRows().isEmpty());

        ShowStmt external = (ShowStmt) UtFrameUtils.parseStmtWithNewParser("show tables from hive0.tpch", ctx);
        Assertions.assertFalse(ShowExecutor.execute(external, ctx).getResultRows().isEmpty());
    }
}
