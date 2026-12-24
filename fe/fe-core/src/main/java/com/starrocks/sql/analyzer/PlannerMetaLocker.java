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
package com.starrocks.sql.analyzer;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.InternalCatalog;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.catalog.View;
import com.starrocks.common.Pair;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.CatalogMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.MetadataMgr;
import com.starrocks.sql.ast.AlterMaterializedViewStmt;
import com.starrocks.sql.ast.AlterTableStmt;
import com.starrocks.sql.ast.AlterViewStmt;
import com.starrocks.sql.ast.AstTraverser;
import com.starrocks.sql.ast.CTERelation;
import com.starrocks.sql.ast.DeleteStmt;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.MergeIntoStmt;
import com.starrocks.sql.ast.MergeWhenClause;
import com.starrocks.sql.ast.MergeWhenMatchedUpdateClause;
import com.starrocks.sql.ast.MergeWhenNotMatchedInsertClause;
import com.starrocks.sql.ast.ParseNode;
import com.starrocks.sql.ast.QueryRelation;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.Relation;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.SetOperationRelation;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.SubqueryRelation;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.ast.TableRelation;
import com.starrocks.sql.ast.UnionRelation;
import com.starrocks.sql.ast.UpdateStmt;
import com.starrocks.sql.ast.ViewRelation;
import com.starrocks.sql.ast.expression.DictQueryExpr;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.common.ErrorType;
import com.starrocks.sql.common.StarRocksPlannerException;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * QueryLocker is used to obtain the lock corresponding to the metadata used in Query
 * Will acquire the read locks of all tables involved in the query
 * and the intention read locks of the database where the tables are located.
 * <p>
 * In terms of compatibility, when Config.use_lock_manager is turned off,
 * it will be consistent with the original db-lock logic
 * and obtain the db-read-lock of all dbs involved in the query.
 */
public class PlannerMetaLocker implements AutoCloseable {
    private static final Logger LOG = LogManager.getLogger(PlannerMetaLocker.class);

    // Map database id -> database
    private Map<Long, Database> dbs = Maps.newTreeMap(Long::compareTo);

    private UUID queryId;

    /**
     * Bound on every later acquisition through {@link #lockForPlanning()}, or negative for none. A caller that
     * takes the lock with {@link #tryLock} sets it, so that a planner which releases the lock mid-way and takes
     * it back -- the optimistic INSERT path -- waits no longer on the way back than the caller did going in.
     */
    private long acquireTimeoutMs = -1;

    /**
     * Map database id -> table id set, Use db id as sort key to avoid deadlock,
     * lockTablesWithIntensiveDbLock can internally guarantee the order of locking,
     * so the table ids do not need to be ordered here.
     */
    private Map<Long, Set<Long>> tables = Maps.newTreeMap(Long::compareTo);

    /**
     * Stack of acquisitions still owed a matching {@code unlock()}. Each successful
     * {@link #lock()} / {@link #tryLock} pushes the list of {@code (dbId, tableIds)} entries it
     * acquired; each {@link #unlock()} pops the most recent frame and releases its entries in
     * reverse order. {@link #close()} drains the whole stack.
     *
     * <p>This makes nested lock/unlock symmetric without a separate depth counter. Nesting
     * happens for real on the optimistic-retry path:
     * {@link com.starrocks.sql.InsertPlanner#buildExecPlanWithRetry} unlocks during planning then
     * re-locks before validation, and {@link com.starrocks.sql.StatementPlanner#reAnalyzeStmt}
     * additionally does {@code try { lock(); ... } finally { unlock(); }} on the SAME instance
     * inside the retry iteration. The underlying {@link Locker} is reentrant (LockManager
     * refcounts per rid), so each lock()/unlock() pair only adjusts its own refCount slot and a
     * full unwind leaves the LockManager balanced. An empty stack makes {@code unlock()} a no-op,
     * so callers that always pair lock() with unlock() in a {@code finally} block never hit a
     * spurious "Attempt to unlock lock" when lock() failed partway and rolled itself back.
     */
    private final Deque<List<Map.Entry<Long, Set<Long>>>> heldStack = new ArrayDeque<>();

    /**
     * The database to READ-lock as a whole, in its turn among {@link #tables}, instead of only its tables there; null
     * for none. See {@link #forLoadUnderDatabaseLock}.
     */
    private Long wholeDbId = null;

    /** A view whose body was walked for the lock set, as it was when walked. */
    private record WalkedView(TableName name, View view, String inlineViewDef, long sqlMode) {
    }

    /** A dict_mapping dictionary table, as it resolved for the lock set. */
    private record WalkedDict(TableName name, Table table) {
    }

    /** A [_SYNC_MV_] relation, with the ids of the tables its index name resolved to for the lock set. */
    private record WalkedSyncMV(TableName indexName, Set<Long> baseTableIds) {
    }

    // The session the views were resolved in; null for a locker built by forAllTablesOf, which walks no view body.
    private final ConnectContext session;
    private final List<WalkedView> walkedViews;
    private final List<WalkedSyncMV> walkedSyncMVs;
    private final List<WalkedDict> walkedDicts;
    private boolean walkedViewsChecked = false;
    // Whether the statement reads an external table a policy may apply to; see mayReachExternalTablePolicy.
    private boolean mayReachExternalTablePolicy = false;

    public PlannerMetaLocker(ConnectContext session, StatementBase statementBase) {
        TableCollector collector = new TableCollector(session, dbs, tables);
        collector.visit(statementBase);
        // The databases the statement names, not those of the tables behind a view: they classify the query
        // (resource groups and the like) and stay what the user wrote.
        session.setCurrentSqlDbIds(new HashSet<>(collector.statementDbIds));
        this.queryId = session.getQueryId();
        this.session = session;
        this.walkedViews = collector.walkedViews;
        this.walkedSyncMVs = collector.walkedSyncMVs;
        this.walkedDicts = collector.walkedDicts;
        this.mayReachExternalTablePolicy = collector.mayReachExternalTablePolicy;
    }

    /**
     * Whether the statement reads, directly or through a view, an external table a row access or column masking
     * policy may apply to. Such a policy may read internal tables, and only resolving the external table -- the
     * unlocked pre-pass does that -- tells which: see {@link #addTablesReadByExternalTablePolicies}. So the pre-pass
     * has to run for it even when the statement has no internal table of its own to lock.
     */
    public boolean mayReachExternalTablePolicy() {
        return mayReachExternalTablePolicy;
    }

<<<<<<< HEAD
    private PlannerMetaLocker(UUID queryId, long acquireTimeoutMs) {
=======
    /**
     * Locks what planning a load into {@code destTable} reads: the table itself, and the dictionary tables dict_mapping
     * names in {@code exprs} (the load's column mappings and filter) or in the table's generated columns. Unlike the
     * constructor, this leaves the session's statement databases alone.
     *
     * @param session the names in the expressions resolve in it, as they do when the load's expressions are analyzed
     */
    public static PlannerMetaLocker forLoad(ConnectContext session, Database db, OlapTable destTable,
                                            Collection<Expr> exprs) {
        return new PlannerMetaLocker(session, db, List.of(destTable), exprs);
    }

    /**
     * {@link #forLoad} for a load into several tables of {@code db} that is planned under the READ lock of the whole
     * database. The database is locked in its turn among those of the dictionary tables: taking it on its own, before
     * or after them, would break the order by database id. Such a locker supports {@link #lock()} but not
     * {@link #tryLock}.
     */
    public static PlannerMetaLocker forLoadUnderDatabaseLock(ConnectContext session, Database db,
                                                             Collection<OlapTable> destTables,
                                                             Collection<Expr> exprs) {
        PlannerMetaLocker locker = new PlannerMetaLocker(session, db, destTables, exprs);
        locker.wholeDbId = db.getId();
        locker.dbs.put(db.getId(), db);
        locker.tables.computeIfAbsent(db.getId(), id -> new HashSet<>());
        return locker;
    }

    private PlannerMetaLocker(ConnectContext session, Database db, Collection<OlapTable> destTables,
                              Collection<Expr> exprs) {
        TableCollector collector = new TableCollector(session, dbs, tables, false, false);
        for (OlapTable destTable : destTables) {
            Pair<Database, Table> dest = new Pair<>(db, destTable);
            collector.put(dest);
            // The full schema: a load also computes the generated columns a running schema change is adding
            // (Load#initColumns), which the base schema does not have yet.
            collector.visitGeneratedColumns(destTable.getFullSchema());
        }
        exprs.forEach(collector::visit);
        this.queryId = session.getQueryId();
        this.session = session;
        this.walkedViews = collector.walkedViews;
        this.walkedSyncMVs = collector.walkedSyncMVs;
        this.walkedDicts = collector.walkedDicts;
        this.resolveAgentBaseRelations = false;
    }

    /**
     * Locks tables strictly by captured IDs and never resolves a name: the caller checks under the lock that the IDs
     * still denote the objects it analyzed. Such a locker resolves no {@link Database}, so it supports {@link #lock()}
     * and {@link #unlock()} but not {@link #tryLock}.
     *
     * @param tableIdsByDatabaseId database ID to the IDs of the tables to READ-lock in that database
     */
    public static PlannerMetaLocker forCapturedTableIds(ConnectContext session, Map<Long, Set<Long>> tableIdsByDatabaseId) {
        return new PlannerMetaLocker(session, tableIdsByDatabaseId);
    }

    private PlannerMetaLocker(ConnectContext session, Map<Long, Set<Long>> tableIdsByDatabaseId) {
        tables.putAll(tableIdsByDatabaseId);
        session.setCurrentSqlDbIds(new HashSet<>(tables.keySet()));
        this.queryId = session.getQueryId();
        this.session = session;
        this.walkedViews = List.of();
        this.walkedSyncMVs = List.of();
        this.walkedDicts = List.of();
        this.resolveAgentBaseRelations = false;
    }

    private PlannerMetaLocker(UUID queryId, long acquireTimeoutMs, boolean resolveAgentBaseRelations) {
>>>>>>> 225be68935d... [BugFix][RB-225] Lock the dictionary tables of other databases while planning a Broker Load (#75246)
        this.queryId = queryId;
        this.acquireTimeoutMs = acquireTimeoutMs;
        this.session = null;
        this.walkedViews = List.of();
        this.walkedSyncMVs = List.of();
        this.walkedDicts = List.of();
    }

    /**
     * Fail when a view whose body was walked for the lock set has changed since: its name now stands for another
     * view, or it is defined differently. The bodies are walked before the lock is taken, so a view redefined in
     * between would be expanded by the analyzer to tables this lock does not hold, and read without it.
     *
     * <p>Run once, right after the first acquisition: the views are locked from then on and cannot change any more.
     * A later acquisition -- {@code InsertPlanner} taking the lock back, {@code StatementPlanner#reAnalyzeStmt} --
     * happens after analysis, and whatever it finds is the planner's to validate. Here it fails the statement, which
     * is the caller's to retry: for every user of this class, not only {@code StatementPlanner}, the alternative is
     * planning off tables nobody locked.
     */
    private void checkWalkedViewsOnFirstLock() {
        if (walkedViewsChecked) {
            return;
        }
        walkedViewsChecked = true;
        for (WalkedView walked : walkedViews) {
            Pair<Database, Table> current = resolveTable(session, walked.name());
            View view = walked.view();
            if (current == null || current.second != view || view.getSqlMode() != walked.sqlMode()
                    || !Objects.equals(view.getInlineViewDef(), walked.inlineViewDef())) {
                unlock();
                throw new StarRocksPlannerException(String.format("View %s was changed while the statement was "
                        + "being planned, please retry", walked.name()), ErrorType.INTERNAL_ERROR);
            }
        }
        // The analyzer copies the base table of a [_SYNC_MV_] read while analyzing, before the coverage check of
        // StatementPlanner#copyOlapTablesAndUnlock can see it. A base table dropped and recreated, or an index of that
        // name added or dropped, between the walk and this lock would leave it copying a table this lock does not
        // hold. With those locked, their indexes stay as they are.
        for (WalkedSyncMV walked : walkedSyncMVs) {
            if (!walked.baseTableIds().equals(tableIdsOf(resolveSyncMVBaseTables(session, walked.indexName())))) {
                unlock();
                throw new StarRocksPlannerException(String.format("The base table of %s [_SYNC_MV_] was changed "
                        + "while the statement was being planned, please retry", walked.indexName()),
                        ErrorType.INTERNAL_ERROR);
            }
        }
        // The analyzer looks a dict_mapping dictionary up by name again, under the lock: a table dropped and
        // recreated under that name between the walk and this lock would be read without it.
        for (WalkedDict walked : walkedDicts) {
            Pair<Database, Table> current = resolveTable(session, walked.name());
            if (current == null || current.second != walked.table()) {
                unlock();
                throw new StarRocksPlannerException(String.format("Dictionary table %s was changed while the "
                        + "statement was being planned, please retry", walked.name()), ErrorType.INTERNAL_ERROR);
            }
        }
    }

    /**
     * A locker for every table {@code analyzedStatement} reads, including what analysis brought in: the tables
     * behind a view, the ones a row access or column masking policy reads. The constructor, run on the statement
     * as parsed, sees a view as a name and nothing more.
     *
     * <p>Unlike the constructor, this leaves the session's statement databases alone: they classify the query
     * (resource groups and the like) and stay what the user wrote.
     */
    public PlannerMetaLocker forAllTablesOf(ConnectContext session, StatementBase analyzedStatement) {
        PlannerMetaLocker all = new PlannerMetaLocker(queryId, acquireTimeoutMs);
        TableCollector collector = new TableCollector(session, all.dbs, all.tables);
        collector.analyzed = true;
        collector.visit(analyzedStatement);
        return all;
    }

    /** {@link #forAllTablesOf}, less the tables this locker already locks. */
    public PlannerMetaLocker forTablesNotLockedOf(ConnectContext session, StatementBase analyzedStatement) {
        PlannerMetaLocker missing = forAllTablesOf(session, analyzedStatement);
        for (Map.Entry<Long, Set<Long>> entry : tables.entrySet()) {
            Set<Long> tableIds = missing.tables.get(entry.getKey());
            if (tableIds == null) {
                continue;
            }
            tableIds.removeAll(entry.getValue());
            if (tableIds.isEmpty()) {
                missing.tables.remove(entry.getKey());
                missing.dbs.remove(entry.getKey());
            }
        }
        return missing;
    }

    /**
     * Add the tables read by the policies of the external tables the unlocked analysis pre-pass resolved: the
     * constructor cannot see those, since finding an external table's policies takes the table, i.e. the connector,
     * which it keeps off. The pre-pass has resolved them by now -- outside the lock, on the relations themselves --
     * and stashed what the policy lookups need, so this asks the catalog nothing. Call it before the first
     * acquisition.
     */
    public void addTablesReadByExternalTablePolicies(ConnectContext session, StatementBase statement) {
        TableCollector collector = new TableCollector(session, dbs, tables);
        collector.externalPoliciesOnly = true;
        collector.visit(statement);
    }

    /** Whether every one of {@code boundTables} is among the tables this locker locks, by id. */
    public boolean locksAll(Collection<? extends Table> boundTables) {
        return boundTables.stream().allMatch(table -> locksTable(table.getId()));
    }

    /** Whether every table {@code other} locks is among the tables this locker locks. */
    public boolean locksAll(PlannerMetaLocker other) {
        return other.tables.values().stream().flatMap(Set::stream).allMatch(this::locksTable);
    }

    private boolean locksTable(long tableId) {
        return tables.values().stream().anyMatch(tableIds -> tableIds.contains(tableId));
    }

    /**
     * Try to acquire the lock, return false if the lock cannot be obtained.
     */
    public boolean tryLock(long timeout, TimeUnit unit) {
<<<<<<< HEAD
=======
        return tryLock((locker, dbId, tableIds) ->
                locker.tryLockTablesWithIntensiveDbLock(dbId, tableIds, LockType.READ, timeout, unit));
    }

    /**
     * {@link #tryLock}, where all the acquisitions together wait until {@code deadlineNs}, a {@link System#nanoTime}
     * value, instead of each for the whole timeout.
     */
    public boolean tryLockUntil(long deadlineNs) {
        return tryLock((locker, dbId, tableIds) ->
                locker.tryLockTablesWithIntensiveDbLockUntil(dbId, tableIds, LockType.READ, deadlineNs));
    }

    private interface TablesAcquirer {
        boolean tryLock(Locker locker, long dbId, List<Long> tableIds);
    }

    private boolean tryLock(TablesAcquirer acquirer) {
        Preconditions.checkState(wholeDbId == null, "a whole database lock has no bounded wait");
>>>>>>> 225be68935d... [BugFix][RB-225] Lock the dictionary tables of other databases while planning a Broker Load (#75246)
        Locker locker = new Locker(queryId);

        boolean isLockSuccess = false;
        List<Map.Entry<Long, Set<Long>>> lockedEntries = new ArrayList<>(tables.size());
        try {
            for (Map.Entry<Long, Set<Long>> entry : tables.entrySet()) {
                Database database = dbs.get(entry.getKey());
                if (!locker.tryLockTablesWithIntensiveDbLock(database.getId(), new ArrayList<>(entry.getValue()),
                        LockType.READ, timeout, unit)) {
                    return false;
                }
                lockedEntries.add(entry);
            }
            isLockSuccess = true;
            // Record this acquisition so the matching unlock() releases exactly what it locked.
            heldStack.push(lockedEntries);
        } finally {
            if (!isLockSuccess) {
                // Roll back the entries we did acquire (lockedEntries already records everything
                // needed). Release in reverse order, exception-safe per entry so one failed
                // release doesn't leave the remaining entries leaked.
                for (int i = lockedEntries.size() - 1; i >= 0; i--) {
                    Map.Entry<Long, Set<Long>> entry = lockedEntries.get(i);
                    try {
                        locker.unLockTablesWithIntensiveDbLock(
                                entry.getKey(), new ArrayList<>(entry.getValue()), LockType.READ);
                    } catch (Throwable releaseEx) {
                        LOG.warn("PlannerMetaLocker.tryLock partial rollback: db {} release failed, continuing",
                                entry.getKey(), releaseEx);
                    }
                }
            }
        }
        checkWalkedViewsOnFirstLock();
        return true;
    }

    public boolean isEmpty() {
        return tables.isEmpty();
    }

    public void setAcquireTimeoutMs(long acquireTimeoutMs) {
        this.acquireTimeoutMs = acquireTimeoutMs;
    }

    /** The bound {@link #setAcquireTimeoutMs} set, or negative for none. */
    public long getAcquireTimeoutMs() {
        return acquireTimeoutMs;
    }

    /**
     * {@link #lock()}, unless {@link #setAcquireTimeoutMs} bounded the wait: then {@link #tryLock} with that bound,
     * throwing {@link AcquireTimeoutException} when it runs out. Nothing is held after the throw.
     */
    public void lockForPlanning() {
        if (acquireTimeoutMs < 0) {
            lock();
        } else if (!tryLock(acquireTimeoutMs, TimeUnit.MILLISECONDS)) {
            throw new AcquireTimeoutException(acquireTimeoutMs);
        }
    }

    public static class AcquireTimeoutException extends RuntimeException {
        public AcquireTimeoutException(long timeoutMs) {
            super("failed to re-acquire the planner meta lock within " + timeoutMs + " ms");
        }
    }

    public void lock() {
        Locker locker = new Locker(queryId);
        List<Map.Entry<Long, Set<Long>>> lockedEntries = new ArrayList<>(tables.size());
        try {
            for (Map.Entry<Long, Set<Long>> entry : tables.entrySet()) {
<<<<<<< HEAD
                Database database = dbs.get(entry.getKey());
                List<Long> tableIds = new ArrayList<>(entry.getValue());
                locker.lockTablesWithIntensiveDbLock(database.getId(), tableIds, LockType.READ);
=======
                if (entry.getKey().equals(wholeDbId)) {
                    locker.lockDatabase(wholeDbId, LockType.READ);
                } else {
                    locker.lockTablesWithIntensiveDbLock(entry.getKey(), new ArrayList<>(entry.getValue()),
                            LockType.READ);
                }
>>>>>>> 225be68935d... [BugFix][RB-225] Lock the dictionary tables of other databases while planning a Broker Load (#75246)
                lockedEntries.add(entry);
            }
            // Record this acquisition so the matching unlock() releases exactly what it locked.
            // Each lock() pushes its own frame, so nested calls stack independently and a later
            // unlock() pops them one at a time in reverse acquisition order.
            heldStack.push(lockedEntries);
        } catch (Throwable t) {
            // Partial-acquire rollback at the multi-db level. Inner
            // Locker.lockTablesWithIntensiveDbLock is atomic per-db (it rolls itself back on
            // failure), so a throw here means earlier (db, tableIds) entries are fully held
            // while the current and later ones are not. Release the earlier ones in reverse
            // order before re-throwing. The stack is NOT pushed — we never reached the push, so
            // any outer frame (if this was a nested call) stays exactly as it was.
            for (int i = lockedEntries.size() - 1; i >= 0; i--) {
                Map.Entry<Long, Set<Long>> entry = lockedEntries.get(i);
                try {
                    release(locker, entry);
                } catch (Throwable releaseEx) {
                    LOG.warn("PlannerMetaLocker.lock partial rollback: db {} release failed, continuing",
                            entry.getKey(), releaseEx);
                }
            }
            throw t;
        }
        // Outside the rollback above: a failed check releases what this acquisition took itself.
        checkWalkedViewsOnFirstLock();
    }

    public void unlock() {
        if (heldStack.isEmpty()) {
            // No acquisition currently in scope. Either lock()/tryLock() was never called
            // successfully on this instance, or all prior acquisitions have already been
            // released. This is the safety net that lets callers pair lock() with unlock() in
            // a finally block without spurious "Attempt to unlock lock" when lock() failed
            // partway and rolled back.
            return;
        }
        Locker locker = new Locker();
        // Pop the most recent acquisition and release its entries in reverse order — the
        // mirror image of how lock() acquired them. Each unlock() drops exactly one frame, so
        // nested lock()/unlock() pairs stay symmetric and the underlying reentrant LockManager
        // refCount is decremented once per rid per pop.
        List<Map.Entry<Long, Set<Long>>> entriesToRelease = heldStack.pop();
        for (int i = entriesToRelease.size() - 1; i >= 0; i--) {
            Map.Entry<Long, Set<Long>> entry = entriesToRelease.get(i);
<<<<<<< HEAD
            Database database = dbs.get(entry.getKey());
            List<Long> tableIds = new ArrayList<>(entry.getValue());
            try {
                locker.unLockTablesWithIntensiveDbLock(database.getId(), tableIds, LockType.READ);
=======
            try {
                release(locker, entry);
>>>>>>> 225be68935d... [BugFix][RB-225] Lock the dictionary tables of other databases while planning a Broker Load (#75246)
            } catch (Throwable t) {
                // A fully-balanced lock state should never trigger this; if it does, log and
                // continue so the remaining entries still get released.
                LOG.warn("PlannerMetaLocker.unlock: db {} release failed, continuing", database.getId(), t);
            }
        }
    }

<<<<<<< HEAD
=======
    private void release(Locker locker, Map.Entry<Long, Set<Long>> entry) {
        if (entry.getKey().equals(wholeDbId)) {
            locker.unLockDatabase(wholeDbId, LockType.READ);
        } else {
            locker.unLockTablesWithIntensiveDbLock(entry.getKey(), new ArrayList<>(entry.getValue()), LockType.READ);
        }
    }

    private void pushHeld(List<Map.Entry<Long, Set<Long>>> lockedEntries) {
        heldStack.push(lockedEntries);
        if (!lockedEntries.isEmpty()) {
            HELD_BY_THREAD.get()[0]++;
        }
    }

    /**
     * Whether the current thread holds a planner lock. A table function that runs a search must not be resolved then
     * (see {@link AgentBaseRelations}).
     */
    public static boolean isHeldByCurrentThread() {
        return HELD_BY_THREAD.get()[0] > 0;
    }

>>>>>>> 225be68935d... [BugFix][RB-225] Lock the dictionary tables of other databases while planning a Broker Load (#75246)
    @Override
    public void close() {
        // AutoCloseable contract: release everything this instance still holds, regardless of
        // how many lock()/tryLock() calls have not yet been matched by an explicit unlock().
        // Drain the whole stack so try-with-resources cleanup is total even if the body did
        // multiple lock()s. (No current caller does that, but the contract should hold.)
        while (!heldStack.isEmpty()) {
            unlock();
        }
    }
    /**
     * Collect tables that need to be protected by the PlannerMetaLock
     */
    public static void collectTablesNeedLock(StatementBase statement,
                                             ConnectContext session,
                                             Map<Long, Database> dbs,
                                             Map<Long, Set<Long>> tables) {
        new TableCollector(session, dbs, tables).visit(statement);
    }

    /** {@code tableName} with the session's catalog and database filled in, or null when it stays partial. */
    private static TableName qualify(ConnectContext session, TableName tableName) {
        String catalogName = tableName.getCatalog();
        String dbName = tableName.getDb();
        String tbName = tableName.getTbl();

        if (Strings.isNullOrEmpty(catalogName)) {
            if (!Strings.isNullOrEmpty(session.getCurrentCatalog())) {
                catalogName = session.getCurrentCatalog();
            }
        }

        if (Strings.isNullOrEmpty(dbName)) {
            if (!Strings.isNullOrEmpty(session.getDatabase())) {
                dbName = session.getDatabase();
            }
        }

        if (catalogName == null || dbName == null || tbName == null) {
            return null;
        }
        return new TableName(catalogName, dbName, tbName);
    }

    private static Pair<Database, Table> resolveTable(ConnectContext session, TableName tableName) {
        MetadataMgr metadataMgr = GlobalStateMgr.getCurrentState().getMetadataMgr();

        TableName qualified = qualify(session, tableName);
        if (qualified == null) {
            return null;
        }
        String catalogName = qualified.getCatalog();
        String dbName = qualified.getDb();
        String tbName = qualified.getTbl();

        // Judged on the catalog *name*, because that is what the database is about to be resolved through:
        // any other catalog, resource-mapping included, routes getDb to the connector and yields a
        // connector-minted id that must never be locked. Returning early also keeps lock collection off the
        // network. The check below re-asks the same question of the resolved table object, where the answer
        // for resource-mapping is the opposite one -- see Table#isMetaLockTarget.
        if (!CatalogMgr.isInternalCatalog(catalogName)) {
            return null;
        }

        if (!GlobalStateMgr.getCurrentState().getCatalogMgr().catalogExists(catalogName)) {
            return null;
        }

        Database db = metadataMgr.getDb(session, catalogName, dbName);
        if (db == null) {
            return null;
        }

        Table table = metadataMgr.getTable(session, catalogName, dbName, tbName);
        if (table == null) {
            return null;
        }

        // Only lock what the lock can protect. Same predicate AnalyzerUtils.CopyUnsafeTablesCollector uses to
        // decide who may extend the lock's lifetime, so who gets locked and who decides for how long cannot
        // drift apart. This is what leaves out the internal-database tables whose data lives elsewhere and
        // whose definition is never written in place (resource-mapping HIVE/ICEBERG/HUDI, FILE, MYSQL, JDBC,
        // ELASTICSEARCH, ExternalOlapTable), and it is the anchor for asserting the invariant inside Locker later.
        if (!table.isMetaLockTarget()) {
            return null;
        }

        return new Pair<>(db, table);
    }

    /**
     * The tables that may be behind a {@code [_SYNC_MV_]} relation: every olap table of the database with a rollup or
     * synchronous materialized view of that name. As in {@code Database#getMaterializedViewIndexes}, which the analyzer
     * reads it with, the base index of a table, named after the table, is not one, and the temporary tables of other
     * sessions are left out. The analyzer picks the one whose index is visible; locking every table that has one,
     * visible or not, covers it. Empty when nothing matches -- the analyzer reports that.
     *
     * <p>Run before the lock is taken, and again under it by {@link #checkWalkedViewsOnFirstLock} and the slow path of
     * {@code StatementPlanner#copyOlapTablesAndUnlock}, holding the locks of other tables only. So it reads nothing a
     * concurrent DDL on another table mutates in place: the database's table map is concurrent, and an index name is
     * looked up in its table rather than found by iterating its indexes ({@code Database#getMaterializedViewIndexes}
     * does that, and a rollup change on any table of the database can make it throw). Nor does it take a lock: under
     * the lock it would take one out of order.
     */
    private static List<Pair<Database, Table>> resolveSyncMVBaseTables(ConnectContext session, TableName indexName) {
        TableName qualified = qualify(session, indexName);
        if (qualified == null || !CatalogMgr.isInternalCatalog(qualified.getCatalog())) {
            return List.of();
        }
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(qualified.getDb());
        if (db == null) {
            return List.of();
        }
        List<Pair<Database, Table>> baseTables = new ArrayList<>();
        for (Table table : db.getTables()) {
            if (!(table instanceof OlapTable olapTable) || !olapTable.isMetaLockTarget()) {
                continue;
            }
            if (olapTable.isTemporaryTable() && !olapTable.getSessionId().equals(session.getSessionId())) {
                continue;
            }
            Long indexMetaId = olapTable.getIndexMetaIdByName(qualified.getTbl());
            if (indexMetaId != null && indexMetaId != olapTable.getBaseIndexMetaId()) {
                baseTables.add(new Pair<>(db, olapTable));
            }
        }
        return baseTables;
    }

    private static Set<Long> tableIdsOf(List<Pair<Database, Table>> dbAndTables) {
        Set<Long> tableIds = new HashSet<>();
        dbAndTables.forEach(dbAndTable -> tableIds.add(dbAndTable.second.getId()));
        return tableIds;
    }

    private static class TableCollector extends AstTraverser<Void, Void> {
        private final ConnectContext session;

        private final Map<Long, Database> dbs;
        private final Map<Long, Set<Long>> tables;
        private final Set<Long> statementDbIds = new HashSet<>();
        // > 0 while inside the body of a view
        private int resolvedDepth = 0;
        // The views whose bodies are being walked, so that a definition rewritten into a cycle cannot recurse forever
        private final Set<Long> expandingViews = new HashSet<>();
        // The CTE names of the with clauses in scope, innermost first. A table of the same name stays unlocked only
        // where the analyzer would read the CTE instead, never more: that would leave a table it reads unlocked.
        private final Deque<Set<String>> cteNames = new ArrayDeque<>();
        // Whether the with clause whose CTEs are being walked is WITH RECURSIVE; see visitCTE.
        private boolean inRecursiveWithClause = false;
        private final List<WalkedView> walkedViews = new ArrayList<>();
        private final List<WalkedSyncMV> walkedSyncMVs = new ArrayList<>();
        private final List<WalkedDict> walkedDicts = new ArrayList<>();
        // Whether the relations being walked get a policy injected by the analyzer, besides the ones the statement
        // flags itself: everything in the body of a view so flagged (see QueryAnalyzer#inheritPolicyRewriteFlag).
        private boolean inBodyRewrittenByPolicy = false;
        // Collect nothing but what the policies of already resolved external tables read.
        private boolean externalPoliciesOnly = false;
        // Walking an analyzed statement: every policy the analyzer applied is in it already, as the subquery it was
        // rewritten to (QueryAnalyzer clears the relation's policy flag then), and the tables it reads are walked as
        // any other. A relation still flagged had no policy when analyzed, so looking its policies up again -- per
        // column, through Ranger -- would only find what the statement does not read.
        private boolean analyzed = false;
        private boolean mayReachExternalTablePolicy = false;

        public TableCollector(ConnectContext session, Map<Long, Database> dbs, Map<Long, Set<Long>> tables) {
            this.session = session;
            this.dbs = dbs;
            this.tables = tables;
        }

        @Override
        public Void visitInsertStatement(InsertStmt node, Void context) {
            TableRef tableRef = node.getTableRef();
            TableName tableName = TableName.fromTableRef(tableRef);
            Pair<Database, Table> dbAndTable = resolveTable(session, tableName);
            put(dbAndTable);
            visitGeneratedColumns(dbAndTable);
            return super.visitInsertStatement(node, context);
        }

        @Override
        public Void visitUpdateStatement(UpdateStmt node, Void context) {
            TableRef tableRef = node.getTableRef();
            TableName tableName = TableName.fromTableRef(tableRef);
            Pair<Database, Table> dbAndTable = resolveTable(session, tableName);
            put(dbAndTable);
            visitGeneratedColumns(dbAndTable);
            // Same reason as the MERGE INTO override below: this runs before Analyzer.analyze, so
            // getQueryStatement() is null and super's traversal reaches nothing. Until the analyzer folds
            // them into one query, the tables an UPDATE reads live in the raw FROM clause, the CTEs, the
            // where predicate's subqueries and the assignment expressions.
            visitRawDmlClauses(node.getCommonTableExpressions(), node.getFromRelations(), node.getWherePredicate());
            if (node.getAssignments() != null) {
                node.getAssignments().forEach(assignment -> visitIfPresent(assignment.getExpr()));
            }
            return super.visitUpdateStatement(node, context);
        }

        @Override
        public Void visitDeleteStatement(DeleteStmt node, Void context) {
            TableRef tableRef = node.getTableRef();
            TableName tableName = TableName.fromTableRef(tableRef);
            Pair<Database, Table> dbAndTable = resolveTable(session, tableName);
            put(dbAndTable);
            visitGeneratedColumns(dbAndTable);
            // See the UPDATE override: the raw USING clause, the CTEs and the where predicate's subqueries
            // are where a DELETE's other tables are before the analyzer builds its query statement.
            visitRawDmlClauses(node.getCommonTableExpressions(), node.getUsingRelations(),
                    node.getWherePredicate());
            return super.visitDeleteStatement(node, context);
        }

        /**
         * Lock what planning will read, and therefore what it may snapshot: {@code StatementPlanner} copies
         * every OlapTable of the analyzed statement while this lock is held, and a table that never made it
         * into the lock set would be copied without one.
         */
        private void visitRawDmlClauses(List<CTERelation> cteRelations, List<Relation> relations,
                                        Expr wherePredicate) {
            withCtes(cteRelations, false, () -> {
                if (cteRelations != null) {
                    cteRelations.forEach(this::visitIfPresent);
                }
                if (relations != null) {
                    relations.forEach(this::visitIfPresent);
                }
                visitIfPresent(wherePredicate);
            });
        }

        private void visitIfPresent(ParseNode node) {
            if (node != null) {
                visit(node);
            }
        }

        @Override
        public Void visitMergeIntoStatement(MergeIntoStmt node, Void context) {
            TableRef tableRef = node.getTableRef();
            TableName tableName = TableName.fromTableRef(tableRef);
            Pair<Database, Table> dbAndTable = resolveTable(session, tableName);
            put(dbAndTable);
            visitGeneratedColumns(dbAndTable);
            // PlannerMetaLocker is constructed in StatementPlanner BEFORE
            // Analyzer.analyze runs, so node.getQueryStatement() is null at
            // this point. super's default traversal walks the analyzed
            // QueryStatement and would skip the raw USING source — visit the
            // source relation explicitly so its tables are locked alongside
            // the target before the analyzer resolves the join.
            if (node.getSourceRelation() != null) {
                visit(node.getSourceRelation());
            }
            // The ON condition and the WHEN clauses are raw too, and may call dict_mapping or hold a subquery.
            visitIfPresent(node.getMergeCondition());
            if (node.getWhenClauses() != null) {
                for (MergeWhenClause clause : node.getWhenClauses()) {
                    visitIfPresent(clause.getOptionalCondition());
                    if (clause instanceof MergeWhenMatchedUpdateClause update && update.getAssignments() != null) {
                        update.getAssignments().forEach(assignment -> visitIfPresent(assignment.getExpr()));
                    } else if (clause instanceof MergeWhenNotMatchedInsertClause insert && insert.getValues() != null) {
                        insert.getValues().forEach(this::visitIfPresent);
                    }
                }
            }
            return super.visitMergeIntoStatement(node, context);
        }

        @Override
        public Void visitAlterTableStatement(AlterTableStmt statement, Void context) {
            Pair<Database, Table> dbAndTable = resolveTable(session, 
                    com.starrocks.catalog.TableName.fromTableRef(statement.getTableRef()));
            put(dbAndTable);
            return super.visitAlterTableStatement(statement, context);
        }

        @Override
        public Void visitAlterViewStatement(AlterViewStmt statement, Void context) {
            Pair<Database, Table> dbAndTable = resolveTable(session, 
                    com.starrocks.catalog.TableName.fromTableRef(statement.getTableRef()));
            put(dbAndTable);
            return super.visitAlterViewStatement(statement, context);
        }

        @Override
        public Void visitAlterMaterializedViewStatement(AlterMaterializedViewStmt statement, Void context) {
            Pair<Database, Table> dbAndTable = resolveTable(session, 
                    com.starrocks.catalog.TableName.fromTableRef(statement.getMvTableRef()));
            put(dbAndTable);
            return super.visitAlterMaterializedViewStatement(statement, context);
        }

        @Override
        public Void visitSelect(SelectRelation node, Void context) {
            withCtes(node.getCteRelations(), node.isHasRecursiveCTE(), () -> super.visitSelect(node, context));
            return null;
        }

        @Override
        public Void visitSetOp(SetOperationRelation node, Void context) {
            withCtes(node.getCteRelations(), node.isHasRecursiveCTE(), () -> {
                super.visitSetOp(node, context);
                // the ORDER BY over the whole set operation, which the inherited traversal misses
                if (node.getOrderBy() != null) {
                    node.getOrderBy().forEach(element -> visitIfPresent(element.getExpr()));
                }
            });
            return null;
        }

        /**
         * In {@code WITH x AS (...) (SELECT ...)} the parser puts the with clause on the parenthesized query, a
         * subquery, and the analyzer reads it there as on any query. {@link AstTraverser} walks only the subquery's
         * query, so walk its CTEs here: their tables are read whether or not the query uses them, and a name the
         * query reads that they define is a CTE, not a table.
         */
        @Override
        public Void visitSubqueryRelation(SubqueryRelation node, Void context) {
            withCtes(node.getCteRelations(), node.isHasRecursiveCTE(), () -> {
                node.getCteRelations().forEach(cte -> visit(cte, context));
                super.visitSubqueryRelation(node, context);
            });
            return null;
        }

        /**
         * Run {@code body} in a new with-clause scope, which {@link #visitCTE} fills as the CTEs are walked.
         * {@code recursive}: whether the clause is WITH RECURSIVE.
         */
        private void withCtes(List<CTERelation> cteRelations, boolean recursive, Runnable body) {
            boolean scoped = cteRelations != null && !cteRelations.isEmpty();
            boolean enclosingRecursive = inRecursiveWithClause;
            if (scoped) {
                cteNames.push(new HashSet<>());
            }
            inRecursiveWithClause = recursive;
            try {
                body.run();
            } finally {
                inRecursiveWithClause = enclosingRecursive;
                if (scoped) {
                    cteNames.pop();
                }
            }
        }

        /**
         * A CTE's name comes into scope where the analyzer brings it in: after its own definition, so in
         * {@code WITH t0 AS (SELECT * FROM t0)} the inner {@code t0} is the table, but before the recursive
         * members of a recursive one, where a self-reference is the CTE.
         */
        @Override
        public Void visitCTE(CTERelation node, Void context) {
            if (node.isRecursive() && !node.isAnchor()) {
                // A reference to a recursive CTE, in an analyzed statement: it shares the definition's query, which
                // contains it. AstTraverser#visitCTE stops here too; walking on would go round the cycle for good.
                return null;
            }
            UnionRelation union = AnalyzerUtils.recursiveCteUnion(node, inRecursiveWithClause);
            if (union == null) {
                super.visitCTE(node, context);
                declareCte(node);
                return null;
            }
            // The union's own with clause is in scope for all its operands, as the analyzer has it, so a name an
            // operand reads that the clause defines is that CTE, not a table to lock. The recursive CTE's own name
            // belongs to the enclosing with clause, which has to keep it once the union's scope is left.
            Set<String> enclosingScope = cteNames.peek();
            List<QueryRelation> operands = union.getRelations();
            withCtes(union.getCteRelations(), union.isHasRecursiveCTE(), () -> {
                union.getCteRelations().forEach(cte -> visit(cte, context));
                // The anchor, the first operand, comes before the name; the recursive members after it.
                visit(operands.get(0), context);
                declareCte(enclosingScope, node);
                for (QueryRelation member : operands.subList(1, operands.size())) {
                    visit(member, context);
                }
            });
            return null;
        }

        /** Bring the name of {@code cte} into scope in the with clause being walked. */
        private void declareCte(CTERelation cte) {
            declareCte(cteNames.peek(), cte);
        }

        /** Bring the name of {@code cte} into {@code scope}, a with clause's scope; none when null. */
        private void declareCte(Set<String> scope, CTERelation cte) {
            if (scope != null && cte.getName() != null) {
                scope.add(cte.getName());
            }
        }

        /** An unqualified name a with clause in scope declares: the analyzer reads the CTE, not a table. */
        private boolean isCteReference(TableName name) {
            return name != null && Strings.isNullOrEmpty(name.getCatalog()) && Strings.isNullOrEmpty(name.getDb())
                    && cteNames.stream().anyMatch(names -> names.contains(name.getTbl()));
        }

        @Override
        public Void visitTable(TableRelation node, Void context) {
            if (externalPoliciesOnly) {
                visitExternalTablePolicies(node);
                return null;
            }
            if (isCteReference(node.getName())) {
                return null;
            }
            noteExternalTablePolicy(node);
            if (node.isSyncMVQuery()) {
                // [_SYNC_MV_] names a materialized index, not a table: resolving it as a table finds nothing, which
                // left the base table the analyzer copies out of the lock set -- copied unlocked on the fast path,
                // and failing the coverage check in StatementPlanner#copyOlapTablesAndUnlock on the slow one.
                // A base table is never a view, and policies are not applied to a [_SYNC_MV_] read.
                List<Pair<Database, Table>> baseTables = resolveSyncMVBaseTables(session, node.getName());
                baseTables.forEach(this::put);
                walkedSyncMVs.add(new WalkedSyncMV(node.getName(), tableIdsOf(baseTables)));
                return null;
            }
            Pair<Database, Table> dbAndTable = resolveTable(session, node.getName());
            put(dbAndTable);
            if (dbAndTable == null) {
                return null;
            }
            visitGeneratedColumns(dbAndTable);
            boolean rewrittenByPolicy = (inBodyRewrittenByPolicy || node.isNeedRewrittenByPolicy())
                    && !node.isSyncMVQuery() && !node.isCacheStatsQuery();
            if (rewrittenByPolicy && !analyzed) {
                visitPolicyBodies(new TableName(InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME,
                        dbAndTable.first.getFullName(), dbAndTable.second.getName()), dbAndTable.second);
            }
            if (dbAndTable.second instanceof View view) {
                walkedViews.add(new WalkedView(node.getName(), view, view.getInlineViewDef(), view.getSqlMode()));
                visitViewBody(view, rewrittenByPolicy);
            }
            return null;
        }

        /**
         * Before analysis a view is a name and nothing more, yet planning reads the tables behind it -- and copies
         * them, when it runs off copies. Lock those too, by walking the body here.
         */
        private void visitViewBody(View view, boolean rewrittenByPolicy) {
            if (!expandingViews.add(view.getId())) {
                return;
            }
            // The name scope and resolvedDepth are visitOutsideTheStatement's.
            try {
                visitOutsideTheStatement(rewrittenByPolicy, () -> visit(view.getQueryStatement()));
            } finally {
                expandingViews.remove(view.getId());
            }
        }

        /**
         * The analyzer applies a row access or column masking policy by injecting it as a subquery over the relation
         * it guards (SecurityPolicyRewriteRule), and a policy may read other tables -- a mapping table, say. Before
         * analysis nothing of that is in the statement; lock those tables too, by walking the policy expressions here.
         * The analyzer does not apply policies to what a policy reads, so neither does this.
         */
        private void visitPolicyBodies(TableName name, Table table) {
            List<Expr> bodies = new ArrayList<>();
            try {
                // The analyzer's own lookup is the one that counts (and, under Ranger, the one audited).
                Expr rowAccess = Authorizer.getRowAccessPolicyWithoutAudit(session, name);
                if (rowAccess != null) {
                    bodies.add(rowAccess);
                }
                // The columns SecurityPolicyRewriteRule#buildView masks.
                List<Column> columns = table.getBaseSchema().stream()
                        .filter(c -> !c.getType().isUnknown()).filter(Column::isVisible).toList();
                Map<String, Expr> masking = Authorizer.getColumnMaskingPolicyWithoutAudit(session, name, columns);
                if (masking != null) {
                    bodies.addAll(masking.values());
                }
            } catch (RuntimeException e) {
                // The analyzer looks the policies up again, and reports what fails.
                return;
            }
            if (!bodies.isEmpty()) {
                boolean enclosingExternalPoliciesOnly = externalPoliciesOnly;
                externalPoliciesOnly = false;
                try {
                    visitOutsideTheStatement(false, () -> bodies.forEach(this::visit));
                } finally {
                    externalPoliciesOnly = enclosingExternalPoliciesOnly;
                }
            }
        }

        /** Asks the access controller only, by name: resolving the external table is the pre-pass's to do. */
        private void noteExternalTablePolicy(TableRelation node) {
            if (mayReachExternalTablePolicy || node.getName() == null
                    || !(inBodyRewrittenByPolicy || node.isNeedRewrittenByPolicy())) {
                return;
            }
            TableName name = qualify(session, node.getName());
            if (name != null && !CatalogMgr.isInternalCatalog(name.getCatalog())) {
                try {
                    mayReachExternalTablePolicy = Authorizer.mayHavePolicy(session, name);
                } catch (RuntimeException e) {
                    // A catalog the access controllers do not know: the analyzer reports it.
                }
            }
        }

        /**
         * An external table the pre-pass resolved carries its table, and is named the way the pre-pass keyed what it
         * stashed for the policy lookups (see Authorizer#preResolvePolicyTarget). An internal view is followed into
         * the bodies the pre-pass resolved for it (PreResolvedViewBodies), where its external tables are resolved the
         * same way; the view inherits the policy rewrite to its body, as in QueryAnalyzer#inheritPolicyRewriteFlag.
         * What the pre-pass did not resolve is left to the analyzer, as before.
         */
        private void visitExternalTablePolicies(TableRelation node) {
            if (isCteReference(node.getName()) || node.isSyncMVQuery() || node.isCacheStatsQuery()) {
                return;
            }
            TableName name = node.getName() == null ? null : qualify(session, node.getName());
            if (name == null) {
                return;
            }
            boolean rewrittenByPolicy = inBodyRewrittenByPolicy || node.isNeedRewrittenByPolicy();
            if (!CatalogMgr.isInternalCatalog(name.getCatalog())) {
                if (rewrittenByPolicy && node.getTable() != null) {
                    visitPolicyBodies(name, node.getTable());
                }
                return;
            }
            Pair<Database, Table> dbAndTable = resolveTable(session, name);
            if (node.isCreateByPolicyRewritten()) {
                // Already analyzed -- the deferred-lock INSERT analyzes its SELECT before taking the lock -- so a
                // policy is in the statement as the subquery it was rewritten to, and this table is what it reads.
                resolvedDepth++;
                try {
                    put(dbAndTable);
                } finally {
                    resolvedDepth--;
                }
                return;
            }
            if (dbAndTable == null || !(dbAndTable.second instanceof View view) || !expandingViews.add(view.getId())) {
                return;
            }
            try {
                // The bodies the pre-pass parsed for this view, which expansion will take.
                List<QueryStatement> bodies = session.getPreResolvedState().viewBodies().peek(view);
                visitOutsideTheStatement(rewrittenByPolicy, () -> bodies.forEach(this::visit));
            } finally {
                expandingViews.remove(view.getId());
            }
        }

        /**
         * Walk what the analyzer will bring into the statement: tables locked, but not counted among the databases
         * the statement names. It is its own name scope -- a CTE of the enclosing statement does not shadow a table
         * in it.
         */
        private void visitOutsideTheStatement(boolean rewrittenByPolicy, Runnable walk) {
            Deque<Set<String>> enclosingCtes = new ArrayDeque<>(cteNames);
            boolean enclosingRewrittenByPolicy = inBodyRewrittenByPolicy;
            cteNames.clear();
            inBodyRewrittenByPolicy = rewrittenByPolicy;
            resolvedDepth++;
            try {
                walk.run();
            } catch (StarRocksPlannerException e) {
                // A definition that does not parse is the analyzer's to report.
            } finally {
                resolvedDepth--;
                inBodyRewrittenByPolicy = enclosingRewrittenByPolicy;
                cteNames.clear();
                cteNames.addAll(enclosingCtes);
            }
        }

        /**
         * dict_mapping names its dictionary table in a string literal, which the analyzer resolves and reads (the
         * versions of all its partitions) under the lock: lock it too. The analyzer always looks it up in the
         * internal catalog, the database defaulting to the session's. It is a lock dependency only: the database
         * the statement reads, used to classify it into a resource group, does not change.
         */
        @Override
        public Void visitDictQueryExpr(DictQueryExpr node, Void context) {
            List<Expr> params = node.getParams() == null ? List.of() : node.getParams().exprs();
            if (!params.isEmpty() && params.get(0) instanceof StringLiteral literal) {
                String[] parts = literal.getStringValue().split("\\.");
                TableName name = null;
                if (parts.length == 1) {
                    name = new TableName(InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME, null, parts[0]);
                } else if (parts.length == 2) {
                    name = new TableName(InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME, parts[0], parts[1]);
                }
                if (name != null) {
                    Pair<Database, Table> dict = resolveTable(session, name);
                    put(dict, false);
                    if (dict != null) {
                        walkedDicts.add(new WalkedDict(name, dict.second));
                    }
                }
            }
            return visitExpression(node, context);
        }

        /**
         * The analyzer analyzes the generated-column expressions of a table it scans or writes, and one may call
         * dict_mapping: walk them for the tables they read. Their names resolve as the analyzer resolves them.
         */
        private void visitGeneratedColumns(Pair<Database, Table> dbAndTable) {
            if (dbAndTable == null || !(dbAndTable.second instanceof OlapTable table) || !table.hasGeneratedColumn()) {
                return;
            }
            // Only the dictionary names, string literals, matter here: walk the stored expressions as they are. No lock
            // is held, and getGeneratedColumnExpr would write the current column names into the table's own copy. Do
            // not lock the table instead: this walk has no wait bound, and may run with other tables locked.
            for (Column column : table.getBaseSchema()) {
                Expr expr = column.getStoredGeneratedColumnExpr();
                if (expr != null) {
                    visitOutsideTheStatement(false, () -> visit(expr));
                }
            }
        }

        @Override
        public Void visitView(ViewRelation node, Void context) {
            Pair<Database, Table> dbAndTable = resolveTable(session, node.getName());
            put(dbAndTable);
            return visit(node.getQueryStatement(), context);
        }

        private void put(Pair<Database, Table> dbAndTable) {
            put(dbAndTable, true);
        }

        private void put(Pair<Database, Table> dbAndTable, boolean statementDb) {
            if (dbAndTable != null) {
                Database database = dbAndTable.first;
                Table table = dbAndTable.second;

                dbs.putIfAbsent(database.getId(), database);
                tables.computeIfAbsent(database.getId(), k -> new HashSet<>()).add(table.getId());
                if (statementDb && resolvedDepth == 0) {
                    statementDbIds.add(database.getId());
                }
            }
        }
    }
}
