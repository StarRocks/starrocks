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

package com.starrocks.server;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.HashBasedTable;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Table;
import com.starrocks.common.CloseableLock;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.qe.ConnectScheduler;
import com.starrocks.service.ExecuteEnv;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

// TemporaryTableMgr is used to manage all temporary tables in the cluster,
// all interfaces are thread-safe.
public class TemporaryTableMgr {
    private static final Logger LOG = LogManager.getLogger(TemporaryTableMgr.class);

    // TemporaryTableTable is used to manage all temporary tables created by a session,
    // all interfaces are thread-safe
    private static class TemporaryTableTable {
        // database id, table name, table id
        private Table<Long, String, Long> temporaryTables = HashBasedTable.create();

        private ReadWriteLock rwLock = new ReentrantReadWriteLock();
        private long createTime;

        public TemporaryTableTable(long createTime) {
            this.createTime = createTime;
        }

        public long getCreateTime() {
            return createTime;
        }

        public Long getTableId(Long databaseId, String tableName) {
            try (CloseableLock ignored = CloseableLock.lock(this.rwLock.readLock())) {
                return temporaryTables.get(databaseId, tableName);
            }
        }

        public void addTable(Long databaseId, String tableName, Long tableId) {
            try (CloseableLock ignored = CloseableLock.lock(this.rwLock.writeLock())) {
                Preconditions.checkArgument(!temporaryTables.contains(databaseId, tableName), "table already exists");
                temporaryTables.put(databaseId, tableName, tableId);
            }
        }

        public void removeTable(Long databaseId, String tableName) {
            try (CloseableLock ignored = CloseableLock.lock(this.rwLock.writeLock())) {
                temporaryTables.remove(databaseId, tableName);
            }
        }

        public void removeTables(Long databaseId) {
            try (CloseableLock ignored = CloseableLock.lock(this.rwLock.writeLock())) {
                temporaryTables.row(databaseId).clear();
            }
        }

        public Table<Long, String, Long> getAllTables() {
            try (CloseableLock ignored = CloseableLock.lock(this.rwLock.readLock())) {
                return HashBasedTable.create(temporaryTables);
            }
        }

        public List<String> listTables(long databaseId) {
            try (CloseableLock ignored = CloseableLock.lock(this.rwLock.readLock())) {
                Map<String, Long> row = temporaryTables.row(databaseId);
                if (row == null) {
                    return Lists.newArrayList();
                }
                return new ArrayList<>(row.keySet());
            }
        }

        public boolean isEmpty() {
            try (CloseableLock ignored = CloseableLock.lock(this.rwLock.readLock())) {
                return temporaryTables.isEmpty();
            }
        }
    }

    // session id -> TemporaryTableTable
    private Map<UUID, TemporaryTableTable> tablesMap = Maps.newConcurrentMap();
    private ReadWriteLock rwLock = new ReentrantReadWriteLock();

    public void addTemporaryTable(UUID sessionId, long databaseId, String tableName, long tableId) {
        // The table goes into the session's entry under the same lock as the entry is created or found with, so that
        // removeSessionIfUnused cannot take the entry away in between.
        try (CloseableLock ignored = CloseableLock.lock(rwLock.writeLock())) {
            tablesMap.computeIfAbsent(sessionId, k -> new TemporaryTableTable(System.nanoTime()))
                    .addTable(databaseId, tableName, tableId);
        }
        LOG.info("add temporary table, session[{}], db id[{}], table name[{}], table id[{}]",
                sessionId.toString(), databaseId, tableName, tableId);
    }

    /**
     * Registers a temporary table that this FE loads from an image or replays from the journal, under the session
     * that created it. Only the thread that loads an image or replays the journal calls it, and while an FE is not
     * the leader no other thread adds or drops its temporary tables, so the steps below need not be atomic.
     *
     * <p>Unlike {@link #addTemporaryTable}, it accepts a second table of the same name in the session. Versions that
     * registered the tables of an image under random sessions could write one: a leader that had loaded a table
     * from its image did not find it under the session, so the session could create another table of that name.
     * The session keeps the newer table, which has the larger id, as that leader did. The older one goes under a
     * new random session, which no FE reports as alive, so the cleaner on the leader drops it.
     */
    public void addLoadedTemporaryTable(UUID sessionId, long databaseId, String tableName, long tableId) {
        TemporaryTableTable tables = tablesMap.get(sessionId);
        Long registeredId = tables == null ? null : tables.getTableId(databaseId, tableName);
        if (registeredId == null) {
            addTemporaryTable(sessionId, databaseId, tableName, tableId);
            return;
        }
        if (registeredId == tableId) {
            return;
        }
        long olderId = Math.min(registeredId, tableId);
        if (olderId == registeredId) {
            tables.removeTable(databaseId, tableName);
            addTemporaryTable(sessionId, databaseId, tableName, tableId);
        }
        UUID orphanSessionId = UUIDUtil.genUUID();
        addTemporaryTable(orphanSessionId, databaseId, tableName, olderId);
        LOG.warn("session[{}] has two temporary tables named [{}] in db id[{}]; it keeps table id[{}], and table "
                + "id[{}] goes to session[{}] for the cleaner to drop",
                sessionId, tableName, databaseId, Math.max(registeredId, tableId), olderId, orphanSessionId);
    }

    public Long getTable(UUID sessionId, long databaseId, String tableName) {
        TemporaryTableTable tables = tablesMap.get(sessionId);
        if (tables == null) {
            return null;
        }
        return tables.getTableId(databaseId, tableName);
    }

    public boolean tableExists(UUID sessionId, long databaseId, String tblName) {
        return getTable(sessionId, databaseId, tblName) != null;
    }

    public void dropTemporaryTable(UUID sessionId, long databaseId, String tableName) {
        TemporaryTableTable tables = tablesMap.get(sessionId);
        if (tables == null) {
            return;
        }
        tables.removeTable(databaseId, tableName);
        LOG.info("drop temporary table, session[{}], db id[{}], table name[{}]",
                sessionId.toString(), databaseId, tableName);
        removeSessionIfUnused(sessionId);
    }

    /**
     * Drops the registration of the temporary table {@code tableId}, which a replayed journal drops, if the session
     * still registers it under the name: it can register a newer table of that name instead, see
     * {@link #addLoadedTemporaryTable}. Called by the thread that replays the journal, like that method.
     */
    public void dropTemporaryTable(UUID sessionId, long databaseId, String tableName, long tableId) {
        // One read of the entry: the cleaner of a leader that is demoting can still remove it meanwhile.
        TemporaryTableTable tables = tablesMap.get(sessionId);
        Long registeredId = tables == null ? null : tables.getTableId(databaseId, tableName);
        if (registeredId != null && registeredId == tableId) {
            dropTemporaryTable(sessionId, databaseId, tableName);
        }
    }

    public void dropTemporaryTables(UUID sessionId, long databaseId) {
        TemporaryTableTable tables = tablesMap.get(sessionId);
        if (tables == null) {
            return;
        }
        tables.removeTables(databaseId);
        LOG.info("drop all temporary tables on database[{}], session[{}]", databaseId, sessionId.toString());
        removeSessionIfUnused(sessionId);
    }

    /**
     * Removes the entry of a session that has no temporary table left, unless the session is connected to this
     * frontend.
     * <p>
     * The leader removes a session's entry in {@link #removeTemporaryTables} when it cleans the session up, and
     * journals nothing for that: the other frontends replay only the drops of the session's tables, so they remove
     * the entry here once those drops leave it empty. Otherwise every session that ever created a temporary table
     * would keep an empty entry on every other frontend until that frontend restarts.
     * <p>
     * A session connected to this frontend keeps its entry, empty or not, until it disconnects: this frontend reports
     * the session alive to the leader's {@link TemporaryTableCleaner} only while it has an entry for it
     * (FrontendServiceImpl#listSessions), and a follower learns of the session's next temporary table only when it
     * replays the creation, after the leader has added the table. Without the entry, the cleaner could find the
     * session dead in between and drop the new table. {@link com.starrocks.qe.ConnectContext#cleanTemporaryTable}
     * calls this again once the session has disconnected.
     */
    public void removeSessionIfUnused(UUID sessionId) {
        TemporaryTableTable tables = tablesMap.get(sessionId);
        // the connection check walks this frontend's connections, so it runs only for an empty entry
        if (tables == null || !tables.isEmpty() || isConnectedToThisFrontend(sessionId)) {
            return;
        }
        try (CloseableLock ignored = CloseableLock.lock(rwLock.writeLock())) {
            // checked again under the lock addTemporaryTable holds while it adds a table
            tables = tablesMap.get(sessionId);
            if (tables != null && tables.isEmpty()) {
                tablesMap.remove(sessionId);
            }
        }
    }

    private static boolean isConnectedToThisFrontend(UUID sessionId) {
        ConnectScheduler scheduler = ExecuteEnv.getInstance().getScheduler();
        return scheduler != null && scheduler.hasSession(sessionId);
    }

    public Table<Long, String, Long> getTemporaryTables(UUID sessionId) {
        TemporaryTableTable tables = tablesMap.get(sessionId);
        if (tables == null) {
            return HashBasedTable.create();
        }
        return tables.getAllTables();
    }

    public void removeTemporaryTables(UUID sessionId) {
        try (CloseableLock ignored = CloseableLock.lock(rwLock.writeLock())) {
            tablesMap.remove(sessionId);
        }
        LOG.info("remove all temporary tables in session[{}]", sessionId.toString());
    }

    public List<String> listTemporaryTables(UUID sessionId, long databaseId) {
        TemporaryTableTable tables = tablesMap.get(sessionId);
        if (tables == null) {
            return Lists.newArrayList();
        }
        return tables.listTables(databaseId);
    }

    // get all temporary tables under specific databases, return a Table<databaseId, tableId, sessionId>
    public Table<Long, Long, UUID> getAllTemporaryTables(Set<Long> requiredDatabaseIds) {
        Table<Long, Long, UUID> result = HashBasedTable.create();
        try (CloseableLock ignored = CloseableLock.lock(rwLock.readLock())) {
            tablesMap.forEach((sessionId, tables) -> {
                // db id -> table name -> table id
                Table<Long, String, Long> allTables = tables.getAllTables();
                for (Table.Cell<Long, String, Long> cell : allTables.cellSet()) {
                    if (requiredDatabaseIds.contains(cell.getRowKey())) {
                        result.put(cell.getRowKey(), cell.getValue(), sessionId);
                    }
                }
            });
        }
        return result;
    }

    public boolean sessionExists(UUID sessionId) {
        return tablesMap.containsKey(sessionId);
    }

    public Map<UUID, Long> listSessions() {
        Map<UUID, Long> result = Maps.newHashMap();
        try (CloseableLock ignored = CloseableLock.lock(rwLock.readLock())) {
            tablesMap.forEach((sessionId, tables) -> {
                result.put(sessionId, tables.getCreateTime());
            });
        }
        return result;
    }


    @VisibleForTesting
    public void clear() {
        if (tablesMap != null) {
            tablesMap.clear();
        }
    }
}
