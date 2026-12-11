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

package com.starrocks.scheduler.mv;

import com.starrocks.catalog.BaseTableInfo;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.Table;
<<<<<<< HEAD
import com.starrocks.common.tvr.TvrVersionRange;
=======
import com.starrocks.common.Config;
import com.starrocks.common.tvr.TvrTableSnapshot;
import com.starrocks.common.tvr.TvrVersion;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.common.util.concurrent.lock.LockTimeoutException;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.lake.bookmark.AdvancedPartitions;
import com.starrocks.lake.bookmark.BookmarkHolder;
import com.starrocks.lake.bookmark.NativeBookmark;
import com.starrocks.lake.ivm.MvBookmarkOps;
>>>>>>> 29bb48cc9eb... [BugFix][RB-2529] Stage the IVM change window under the MV write lock (#73347)
import com.starrocks.server.GlobalStateMgr;

import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Where a refresh run plans against: the base-table snapshot it pins its scan to. A refresh keeps it on the
 * materialized view, where its later batches and its commit find it. An EXPLAIN / TRACE REFRESH plans the same way
 * against a private copy, so it never changes what a refresh in flight is about to commit.
 */
public abstract class MVRefreshPinState {

    public static MVRefreshPinState of(MaterializedView mv) {
        return new Persisted(mv);
    }

    public static MVRefreshPinState forExplain(MaterializedView mv) {
        return new Explain(mv);
    }

    /** Whether the run started as {@code startTaskRunId} froze the snapshot it scans. */
    public boolean isPinnedBy(String startTaskRunId) {
        String owner = getOwner();
        return owner != null && owner.equals(startTaskRunId);
    }

    /** The start task run id of the job that froze the snapshot, or null when none did. */
    public abstract String getOwner();

    /** The frozen version range of each base table; empty when nothing is frozen. */
    public abstract Map<BaseTableInfo, TvrVersionRange> getFrozenTvrMap();

    public abstract void freeze(String startTaskRunId, Map<BaseTableInfo, TvrVersionRange> frozen)
            throws LockTimeoutException;

    public abstract void clear() throws LockTimeoutException;

    /**
     * Updates the temp TVR state of {@code mv}'s live refresh scheme under the MV write lock. Every writer that
     * replaces the scheme copies it and publishes the copy under that lock, so an update made outside it can land
     * between the copy and the publish and be lost.
     */
    public static void updateTempTvrState(MaterializedView mv,
                                          Consumer<MaterializedView.AsyncRefreshContext> update)
            throws LockTimeoutException {
        Locker locker = new Locker();
        if (!locker.tryLockTableWithIntensiveDbLock(mv.getDbId(), mv.getId(), LockType.WRITE,
                Config.mv_refresh_try_lock_timeout_ms, TimeUnit.MILLISECONDS)) {
            throw new LockTimeoutException(String.format("Materialized view %s refresh failed: failed to acquire "
                    + "its write lock within %d ms to update its staged change window", mv.getName(),
                    Config.mv_refresh_try_lock_timeout_ms));
        }
        try {
            update.accept(mv.getRefreshScheme().getAsyncRefreshContext());
        } finally {
            locker.unLockTableWithIntensiveDbLock(mv.getDbId(), mv.getId(), LockType.WRITE);
        }
    }

    /** The snapshot of {@code table} to read. */
    public abstract TvrVersionRange acquireSnapshot(BaseTableInfo baseTableInfo, Table table);

    private static final class Persisted extends MVRefreshPinState {
        private final MaterializedView mv;

        private Persisted(MaterializedView mv) {
            this.mv = mv;
        }

        private MaterializedView.AsyncRefreshContext refreshContext() {
            return mv.getRefreshScheme().getAsyncRefreshContext();
        }

        @Override
        public String getOwner() {
            return refreshContext().getTempTvrOwnerStartTaskRunId();
        }

        @Override
        public Map<BaseTableInfo, TvrVersionRange> getFrozenTvrMap() {
            return refreshContext().getTempBaseTableInfoTvrDeltaMap();
        }

        @Override
        public void freeze(String startTaskRunId, Map<BaseTableInfo, TvrVersionRange> frozen)
                throws LockTimeoutException {
            updateTempTvrState(mv, context -> context.replaceTempBaseTableInfoTvrDeltaMap(startTaskRunId, frozen));
        }

        @Override
        public void clear() throws LockTimeoutException {
            updateTempTvrState(mv, MaterializedView.AsyncRefreshContext::clearTempBaseTableInfoTvrDeltaState);
        }

        @Override
        public TvrVersionRange acquireSnapshot(BaseTableInfo baseTableInfo, Table table) {
            return GlobalStateMgr.getCurrentState().getMetadataMgr()
                    .acquireTvrSnapshot(baseTableInfo.getDbName(), table, mv.getMvId());
        }
    }

    private static final class Explain extends MVRefreshPinState {
        private final MaterializedView mv;
        private String owner;
        private Map<BaseTableInfo, TvrVersionRange> frozen = Map.of();

        private Explain(MaterializedView mv) {
            this.mv = mv;
        }

        @Override
        public String getOwner() {
            return owner;
        }

        @Override
        public Map<BaseTableInfo, TvrVersionRange> getFrozenTvrMap() {
            return frozen;
        }

        @Override
        public void freeze(String startTaskRunId, Map<BaseTableInfo, TvrVersionRange> frozen) {
            this.owner = startTaskRunId;
            this.frozen = Map.copyOf(frozen);
        }

        @Override
        public void clear() {
            owner = null;
            frozen = Map.of();
        }

        @Override
        public TvrVersionRange acquireSnapshot(BaseTableInfo baseTableInfo, Table table) {
            return GlobalStateMgr.getCurrentState().getMetadataMgr()
                    .acquireTvrSnapshot(baseTableInfo.getDbName(), table, mv.getMvId());
        }
    }
}
