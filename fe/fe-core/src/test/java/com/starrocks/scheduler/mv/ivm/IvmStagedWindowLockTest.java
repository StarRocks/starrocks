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

package com.starrocks.scheduler.mv.ivm;

import com.starrocks.alter.AlterMVJobExecutor;
import com.starrocks.catalog.BaseTableInfo;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.common.tvr.TvrTableSnapshot;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.common.util.concurrent.lock.LockTimeoutException;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.load.loadv2.IVMInsertLoadTxnCallback;
import com.starrocks.qe.ConnectContext;
import com.starrocks.scheduler.MVTaskRunProcessor;
import com.starrocks.scheduler.mv.MVRefreshPinState;
import com.starrocks.scheduler.mv.MVVersionManager;
import com.starrocks.scheduler.persist.MVTaskRunExtraMessage;
import com.starrocks.sql.ast.AlterMaterializedViewStmt;
import com.starrocks.transaction.InsertTxnCommitAttachment;
import com.starrocks.transaction.TransactionException;
import com.starrocks.transaction.TransactionState;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.apache.logging.log4j.Logger;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * An IVM refresh stages the window it reads into the live refresh scheme, and its commit reads it back from there.
 * Other writers replace the whole scheme with a copy they took under the MV write lock; a staging landing between
 * that copy and its publish would be dropped, and the commit would apply the window without advancing the bookmark.
 */
public class IvmStagedWindowLockTest extends MVIVMIcebergTestBase {
    private static final String BASE_TABLE = "iceberg0.unpartitioned_db.t0";
    private static final String MV_QUERY = "SELECT id, data, date FROM `iceberg0`.`unpartitioned_db`.`t0` as a;";
    private static final String ALTER_THREAD = "alter-refresh-manual";

    @Test
    public void testStagingWaitsForAlterRefreshSchemeToPublish() throws Exception {
        MaterializedView mv = createMaterializedViewWithRefreshMode(MV_QUERY, "incremental");
        seedTvrBaselineAtVersionZero(mv);
        advanceTableVersionTo(1L);
        mockListTableDeltaTraitsPerVersion(0L, 0L);

        Thread refreshThread = Thread.currentThread();
        CountDownLatch alterCopied = new CountDownLatch(1);
        AtomicBoolean refreshResumed = new AtomicBoolean();
        AtomicBoolean staged = new AtomicBoolean();
        AtomicBoolean stagedBeforeAlterPublished = new AtomicBoolean();
        AtomicBoolean armed = new AtomicBoolean(true);
        AtomicReference<Throwable> alterError = new AtomicReference<>();
        AtomicReference<Thread> alterThread = new AtomicReference<>();

        new MockUp<MVVersionManager>() {
            @Mock
            public void publishRefreshScheme(Invocation inv, MaterializedView target,
                                             MaterializedView.MvRefreshScheme copiedScheme,
                                             long observedEpoch, Logger logger) throws Exception {
                if (ALTER_THREAD.equals(Thread.currentThread().getName())) {
                    // The ALTER holds the MV write lock and has taken its copy. Publish once the refresh has either
                    // staged or parked waiting for that lock.
                    alterCopied.countDown();
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                    while (!staged.get() && !(refreshResumed.get() && isParked(refreshThread))) {
                        Assertions.assertTrue(System.nanoTime() < deadline, "the refresh neither staged nor waited");
                        Thread.sleep(10);
                    }
                    stagedBeforeAlterPublished.set(staged.get());
                }
                inv.proceed();
            }
        };
        new MockUp<MaterializedView.AsyncRefreshContext>() {
            @Mock
            public void replaceTempBaseTableInfoTvrDeltaMap(Invocation inv, String owner,
                                                            Map<BaseTableInfo, TvrVersionRange> tvrMap) {
                inv.proceed();
                staged.set(true);
            }
        };
        new MockUp<ConnectContext>() {
            @Mock
            public void setTvrStagingOwner(Invocation inv, String owner) throws Exception {
                inv.proceed();
                if (owner == null || !armed.getAndSet(false)) {
                    return;
                }
                // Right before the refresh stages: start an ALTER and let it take its copy first.
                Thread t = new Thread(() -> {
                    try {
                        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
                        ctx.setThreadLocalInfo();
                        String sql = "alter materialized view `test`.`test_mv1` refresh manual";
                        AlterMaterializedViewStmt stmt =
                                (AlterMaterializedViewStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
                        new AlterMVJobExecutor().process(stmt, ctx);
                    } catch (Throwable e) {
                        alterError.set(e);
                        alterCopied.countDown();
                    }
                }, ALTER_THREAD);
                alterThread.set(t);
                t.start();
                Assertions.assertTrue(alterCopied.await(30, TimeUnit.SECONDS));
                refreshResumed.set(true);
            }
        };

        MVTaskRunProcessor run1 = getMVTaskRunProcessor(mv);
        alterThread.get().join(TimeUnit.SECONDS.toMillis(30));
        Assertions.assertNull(alterError.get(), () -> "alter failed: " + alterError.get());
        Assertions.assertFalse(alterThread.get().isAlive());
        Assertions.assertFalse(stagedBeforeAlterPublished.get(), "the refresh staged while the ALTER held the lock");
        Assertions.assertEquals(Map.of("start", "0", "end", "1"), consumedWindow(run1));

        String owner = run1.getMvTaskRunContext().getStatus().getStartTaskRunId();
        MaterializedView.AsyncRefreshContext live = getMv("test_mv1").getRefreshScheme().getAsyncRefreshContext();
        Assertions.assertEquals(owner, live.getTempTvrOwnerStartTaskRunId());

        TransactionState txnState = insertTxnState();
        IVMInsertLoadTxnCallback callback =
                new IVMInsertLoadTxnCallback(mv.getMvId().getDbId(), mv.getId(), owner);
        callback.beforeCommitted(txnState);
        callback.afterCommitted(txnState);
        Assertions.assertEquals(TvrTableSnapshot.of(1L), committedBookmark());

        advanceTableVersionTo(2L);
        mockListTableDeltaTraitsPerVersion(0L, 0L);
        Assertions.assertEquals(Map.of("start", "1", "end", "2"),
                consumedWindow(getMVTaskRunProcessor(getMv("test_mv1"))));
    }

    @Test
    public void testCommitFailsWhenTheStagedWindowIsGone() throws Exception {
        MaterializedView mv = createMaterializedViewWithRefreshMode(MV_QUERY, "incremental");
        seedTvrBaselineAtVersionZero(mv);
        advanceTableVersionTo(1L);
        mockListTableDeltaTraitsPerVersion(0L, 0L);
        MVTaskRunProcessor run1 = getMVTaskRunProcessor(mv);
        String owner = run1.getMvTaskRunContext().getStatus().getStartTaskRunId();

        getMv("test_mv1").getRefreshScheme().getAsyncRefreshContext().clearTempBaseTableInfoTvrDeltaState();

        TransactionState txnState = insertTxnState();
        IVMInsertLoadTxnCallback callback =
                new IVMInsertLoadTxnCallback(mv.getMvId().getDbId(), mv.getId(), owner);
        Assertions.assertThrows(TransactionException.class, () -> callback.beforeCommitted(txnState));
        Assertions.assertNull(((InsertTxnCommitAttachment) txnState.getTxnCommitAttachment())
                .getIvmRefreshCommitInfo());
        Assertions.assertEquals(TvrTableSnapshot.of(0L), committedBookmark());
    }

    @Test
    public void testStagingLockTimeoutLeavesTheWindowUntouched() throws Exception {
        MaterializedView mv = createMaterializedViewWithRefreshMode(MV_QUERY, "incremental");
        new MockUp<Locker>() {
            @Mock
            public boolean tryLockTableWithIntensiveDbLock(Long dbId, Long tableId, LockType lockType, long timeout,
                                                           TimeUnit unit) {
                return false;
            }
        };
        AtomicBoolean updated = new AtomicBoolean();
        Assertions.assertThrows(LockTimeoutException.class,
                () -> MVRefreshPinState.updateTempTvrState(mv, context -> updated.set(true)));
        Assertions.assertFalse(updated.get());
    }

    private static boolean isParked(Thread thread) {
        Thread.State state = thread.getState();
        return state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING;
    }

    private TvrVersionRange committedBookmark() {
        MaterializedView mv = getMv("test_mv1");
        return mv.getRefreshScheme().getAsyncRefreshContext().getBaseTableInfoTvrVersionRangeMap()
                .get(mv.getBaseTableInfos().get(0));
    }

    private static Map<String, String> consumedWindow(MVTaskRunProcessor processor) {
        MVTaskRunExtraMessage extraMessage = processor.getMvTaskRunContext().getStatus().getMvTaskRunExtraMessage();
        return extraMessage.getImvSourceVersionRange().get(BASE_TABLE);
    }
}
