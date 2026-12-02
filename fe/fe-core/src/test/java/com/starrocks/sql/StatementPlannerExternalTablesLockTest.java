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

package com.starrocks.sql;

import com.starrocks.catalog.JDBCResource;
import com.starrocks.catalog.Table;
import com.starrocks.common.FeConstants;
import com.starrocks.connector.MockedMetadataMgr;
import com.starrocks.connector.hive.MockedHiveMetadata;
import com.starrocks.connector.jdbc.MockedJDBCMetadata;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.PlannerMetaLocker;
import com.starrocks.sql.analyzer.QueryAnalyzer;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.plan.ConnectorPlanTestBase;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Regression test for mixed queries (internal + JDBC) where connector metadata fetch can block.
 * The analyzer must not hold PlannerMetaLock while doing connector metadata requests.
 */
public class StatementPlannerExternalTablesLockTest extends ConnectorPlanTestBase {

    private static class BlockingJDBCMetadata extends MockedJDBCMetadata {
        private final CountDownLatch started;
        private final CountDownLatch allowReturn;
        private final AtomicInteger getTableCalls;

        public BlockingJDBCMetadata(Map<String, String> properties,
                                   CountDownLatch started,
                                   CountDownLatch allowReturn,
                                   AtomicInteger getTableCalls) {
            super(properties);
            this.started = started;
            this.allowReturn = allowReturn;
            this.getTableCalls = getTableCalls;
        }

        @Override
        public Table getTable(ConnectContext context, String dbName, String tblName) {
            getTableCalls.incrementAndGet();
            started.countDown();
            try {
                // Simulate connector metadata request blocking
                allowReturn.await(20, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return super.getTable(context, dbName, tblName);
        }
    }

    /** Counts the getTable calls made once {@code locked} says the planner lock is taken. */
    private static class LockRecordingJDBCMetadata extends MockedJDBCMetadata {
        private final AtomicBoolean locked;
        private final AtomicInteger getTableCallsUnderLock;

        public LockRecordingJDBCMetadata(Map<String, String> properties, AtomicBoolean locked,
                                         AtomicInteger getTableCallsUnderLock) {
            super(properties);
            this.locked = locked;
            this.getTableCallsUnderLock = getTableCallsUnderLock;
        }

        @Override
        public Table getTable(ConnectContext context, String dbName, String tblName) {
            if (locked.get()) {
                getTableCallsUnderLock.incrementAndGet();
            }
            return super.getTable(context, dbName, tblName);
        }
    }

    private static class BlockingJDBCQueryMetadata extends MockedJDBCMetadata {
        private final CountDownLatch started;
        private final CountDownLatch allowReturn;
        private final AtomicInteger getTableFromQueryCalls;

        public BlockingJDBCQueryMetadata(Map<String, String> properties,
                                         CountDownLatch started,
                                         CountDownLatch allowReturn,
                                         AtomicInteger getTableFromQueryCalls) {
            super(properties);
            this.started = started;
            this.allowReturn = allowReturn;
            this.getTableFromQueryCalls = getTableFromQueryCalls;
        }

        @Override
        public Table getTableFromQuery(ConnectContext context, String dbName, String query) {
            getTableFromQueryCalls.incrementAndGet();
            started.countDown();
            try {
                allowReturn.await(20, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return super.getTableFromQuery(context, dbName, query);
        }
    }

    private static class BlockingRefreshHiveMetadata extends MockedHiveMetadata {
        private final CountDownLatch refreshStarted;
        private final CountDownLatch allowRefresh;
        private final AtomicInteger getTableCalls;
        private final AtomicInteger refreshCalls;

        private BlockingRefreshHiveMetadata(CountDownLatch refreshStarted,
                                            CountDownLatch allowRefresh,
                                            AtomicInteger getTableCalls,
                                            AtomicInteger refreshCalls) {
            this.refreshStarted = refreshStarted;
            this.allowRefresh = allowRefresh;
            this.getTableCalls = getTableCalls;
            this.refreshCalls = refreshCalls;
        }

        @Override
        public Table getTable(ConnectContext context, String dbName, String tblName) {
            getTableCalls.incrementAndGet();
            return super.getTable(context, dbName, tblName);
        }

        @Override
        public void refreshTable(String srDbName, Table table, List<String> partitionNames, boolean onlyCachedPartitions) {
            refreshCalls.incrementAndGet();
            refreshStarted.countDown();
            try {
                allowRefresh.await(20, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static class FailingRefreshHiveMetadata extends MockedHiveMetadata {
        private final AtomicInteger getTableCalls;
        private final AtomicInteger refreshCalls;

        private FailingRefreshHiveMetadata(AtomicInteger getTableCalls, AtomicInteger refreshCalls) {
            this.getTableCalls = getTableCalls;
            this.refreshCalls = refreshCalls;
        }

        @Override
        public Table getTable(ConnectContext context, String dbName, String tblName) {
            getTableCalls.incrementAndGet();
            return super.getTable(context, dbName, tblName);
        }

        @Override
        public void refreshTable(String srDbName, Table table, List<String> partitionNames, boolean onlyCachedPartitions) {
            refreshCalls.incrementAndGet();
            throw new RuntimeException("mock refresh failure");
        }
    }

    // Tests here call analyzeStatement directly, which leaves the per-statement state for plan() to clear; a source
    // recorded as refreshed by one test would otherwise not be refreshed by the next.
    @AfterEach
    public void clearPreResolvedState() {
        connectContext.getPreResolvedState().clear();
    }

    @Test
    public void testCTEWithInternalTable() throws Exception {
        // Test that CTE with internal table works correctly
        String sql = "with cte as (select * from t0) select * from cte";
        StatementBase stmt = UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
        try {
            StatementPlanner.plan(stmt, connectContext);
        } catch (Exception e) {
            throw new RuntimeException("CTE with internal table test failed: " + e.getMessage(), e);
        }
    }

    @Test
    public void testCTEWithExternalTable() throws Exception {
        // Test that CTE with external table works correctly
        String sql = "with cte as (select * from jdbc0.partitioned_db0.tbl0) select * from cte";
        StatementBase stmt = UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
        try {
            StatementPlanner.plan(stmt, connectContext);
        } catch (Exception e) {
            throw new RuntimeException("CTE with external table test failed: " + e.getMessage(), e);
        }
    }

    @Test
    public void testCTEJoinInternalTable() throws Exception {
        // Test CTE joined with internal table
        String sql = "with cte as (select * from jdbc0.partitioned_db0.tbl0) " +
                     "select * from t0 join cte on t0.v1 = cte.a";
        StatementBase stmt = UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
        try {
            StatementPlanner.plan(stmt, connectContext);
        } catch (Exception e) {
            throw new RuntimeException("CTE join with internal table test failed: " + e.getMessage(), e);
        }
    }

    @Test
    public void testInternalTableCTEJoinExternalTable() throws Exception {
        // Test external table joined with CTE (based on internal table)
        // This is the key scenario: CTE with internal table, joined with external table
        // Should pre-parse external table before acquiring lock on internal tables
        String sql = "with cte as (select * from t0) " +
                     "select * from jdbc0.partitioned_db0.tbl0 " +
                     "join cte on jdbc0.partitioned_db0.tbl0.a = cte.v1";
        StatementBase stmt = UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
        try {
            StatementPlanner.plan(stmt, connectContext);
        } catch (Exception e) {
            throw new RuntimeException("Internal table CTE join external table test failed: "
                    + e.getMessage(), e);
        }
    }

    @Test
    public void testMixedQueryExternalMetadataNotUnderLock() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch allowReturn = new CountDownLatch(1);
        AtomicInteger getTableCalls = new AtomicInteger();

        // Replace jdbc0 metadata with a blocking one
        GlobalStateMgr gsm = GlobalStateMgr.getCurrentState();
        MockedMetadataMgr metadataMgr = (MockedMetadataMgr) gsm.getMetadataMgr();
        Map<String, String> props = new HashMap<>();
        props.put(JDBCResource.TYPE, "jdbc");
        props.put(JDBCResource.DRIVER_CLASS, "org.mariadb.jdbc.Driver");
        props.put(JDBCResource.URI, "jdbc:mariadb://127.0.0.1:3306");
        props.put(JDBCResource.USER, "root");
        props.put(JDBCResource.PASSWORD, "123456");
        props.put(JDBCResource.CHECK_SUM, "xxxx");
        props.put(JDBCResource.DRIVER_URL, "xxxx");
        BlockingJDBCMetadata blocking = new BlockingJDBCMetadata(props, started, allowReturn, getTableCalls);
        metadataMgr.registerMockedMetadata(MockedJDBCMetadata.MOCKED_JDBC_CATALOG_NAME, blocking);

        String sql = "select * from t0 join jdbc0.partitioned_db0.tbl0 on true";
        StatementBase stmt = UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(sql, connectContext);

        AtomicBoolean lockCalled = new AtomicBoolean(false);
        PlannerMetaLocker locker = new PlannerMetaLocker(connectContext, stmt) {
            @Override
            public void lock() {
                // Don't take real locks in UT; just record timing.
                lockCalled.set(true);
            }

            @Override
            public void unlock() {
                // no-op
            }
        };

        AtomicBoolean finished = new AtomicBoolean(false);
        AtomicReference<Throwable> error = new AtomicReference<>();
        Thread t = new Thread(() -> {
            try {
                StatementPlanner.analyzeStatement(stmt, connectContext, locker);
                finished.set(true);
            } catch (Throwable t0) {
                error.set(t0);
            }
        });
        t.start();

        // Wait for getTable to be called and blocking
        Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
        // While connector metadata is blocked, we must not take PlannerMetaLock
        Assertions.assertFalse(lockCalled.get());

        allowReturn.countDown();
        t.join(TimeUnit.SECONDS.toMillis(20));

        if (error.get() != null) {
            throw new RuntimeException(error.get());
        }
        Assertions.assertTrue(finished.get());
        Assertions.assertTrue(lockCalled.get());
        // Analyzer should reuse pre-resolved external table; metadata getTable must not be called twice.
        Assertions.assertEquals(1, getTableCalls.get());
    }

    /**
     * Analyze {@code sql}, which reads jdbc0.partitioned_db0.tbl0 and an internal table, with the JDBC metadata
     * blocking, and assert the lock is not taken while it blocks and the analyzer reuses what the pre-pass resolved.
     */
    private void assertExternalMetadataFetchedBeforeLock(String sql) throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch allowReturn = new CountDownLatch(1);
        AtomicInteger getTableCalls = new AtomicInteger();
        registerBlockingJdbcMetadata(started, allowReturn, getTableCalls);

        StatementBase stmt = UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(sql, connectContext);
        AtomicBoolean lockCalled = new AtomicBoolean(false);
        PlannerMetaLocker locker = new PlannerMetaLocker(connectContext, stmt) {
            @Override
            public void lock() {
                lockCalled.set(true);
            }

            @Override
            public void unlock() {
            }
        };
        Assertions.assertFalse(locker.isEmpty(), "the internal table has to be in the lock set: " + sql);

        AtomicBoolean finished = new AtomicBoolean(false);
        AtomicReference<Throwable> error = new AtomicReference<>();
        Thread t = new Thread(() -> {
            try {
                StatementPlanner.analyzeStatement(stmt, connectContext, locker);
                finished.set(true);
            } catch (Throwable t0) {
                error.set(t0);
            }
        });
        t.start();

        Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
        Assertions.assertFalse(lockCalled.get(), "connector metadata fetched under the lock: " + sql);
        allowReturn.countDown();
        t.join(TimeUnit.SECONDS.toMillis(20));
        if (error.get() != null) {
            throw new RuntimeException(error.get());
        }
        Assertions.assertTrue(finished.get());
        Assertions.assertTrue(lockCalled.get());
        Assertions.assertEquals(1, getTableCalls.get());
    }

    /**
     * An external table read by a subquery in GROUP BY. The lock collection walks GROUP BY before analysis and
     * locks t0, so the external-table pre-pass has to walk it as well: the JDBC lookup must not wait for the
     * analyzer under that lock.
     */
    @Test
    public void testGroupByExternalSubqueryMetadataNotUnderLock() throws Exception {
        assertExternalMetadataFetchedBeforeLock(
                "select count(*) from t0 group by (select count(*) from jdbc0.partitioned_db0.tbl0)");
    }

    /** An external table read under a PIVOT, which the parser moves the FROM clause under, with t0 locked. */
    @Test
    public void testExternalTableUnderPivotMetadataNotUnderLock() throws Exception {
        assertExternalMetadataFetchedBeforeLock("select count(*) from t0 union all "
                + "select x from jdbc0.partitioned_db0.tbl0 pivot (count(*) for a in ('x' as x))");
    }

    /**
     * A non-recursive CTE's name is in scope only after its own definition: inside it, a same-named table is the
     * table. Here the inner tbl0 is the JDBC table of the current database, which the pre-pass must resolve
     * rather than skip as the CTE, or the analyzer fetches it holding t0's lock.
     */
    @Test
    public void testSameNameCteDefinitionFromExternalTableNotUnderLock() throws Exception {
        assertInJdbcDatabase(() -> assertExternalMetadataFetchedBeforeLock(
                "with tbl0 as (select * from tbl0) select * from default_catalog.test.t0 join tbl0 on true"));
    }

    /**
     * In WITH x AS (...) (SELECT ...) the with clause belongs to the parenthesized query, a subquery, and the
     * analyzer reads it there. The JDBC table its CTE reads has to be fetched before the lock is taken, and the
     * query's w is that CTE, not a table to look up in the current catalog.
     */
    @Test
    public void testWithClauseOfAParenthesizedQueryFromExternalTableNotUnderLock() throws Exception {
        assertInJdbcDatabase(() -> assertExternalMetadataFetchedBeforeLock(
                "with w as (select * from tbl0) (select * from default_catalog.test.t0 join w on true)"));
    }

    /** As above, with a CTE the query does not use: the analyzer still reads its body. */
    @Test
    public void testUnusedCteOfAParenthesizedQueryFromExternalTableNotUnderLock() throws Exception {
        assertInJdbcDatabase(() -> assertExternalMetadataFetchedBeforeLock(
                "with x as (select * from tbl0) (select * from default_catalog.test.t0)"));
    }

    /**
     * In WITH RECURSIVE a CTE is in scope after its anchor, so the self-reference in its recursive member is the
     * CTE. With a JDBC current database, taking it for a table would send a lookup through the connector for a table
     * that is not there, although every table the statement reads is internal.
     */
    @Test
    public void testRecursiveCteSelfReferenceIsNotLookedUpInTheCurrentCatalog() throws Exception {
        assertInJdbcDatabase(() -> {
            AtomicInteger getTableCalls = new AtomicInteger();
            registerBlockingJdbcMetadata(new CountDownLatch(1), new CountDownLatch(0), getTableCalls);
            String sql = "with recursive r as (select v1 from default_catalog.test.t0 "
                    + "union all select v1 + 1 from r where v1 < 3) select * from r";
            StatementBase stmt = UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(sql, connectContext);
            try (PlannerMetaLocker locker = new PlannerMetaLocker(connectContext, stmt)) {
                Assertions.assertFalse(locker.isEmpty(), "t0 has to be in the lock set");
                StatementPlanner.analyzeStatement(stmt, connectContext, locker);
            }
            Assertions.assertEquals(0, getTableCalls.get(), "the recursive CTE was looked up as a JDBC table");
        });
    }

    /**
     * The union that defines a recursive CTE can have a with clause of its own, in scope for all the operands: the
     * tbl0 the operands read is the union's tbl0 CTE. With a JDBC current database, taking it for a table would send
     * a lookup through the connector for a table the statement does not read, every table it reads being internal.
     */
    @Test
    public void testRecursiveCteUnionWithClauseIsNotLookedUpInTheCurrentCatalog() throws Exception {
        assertInJdbcDatabase(() -> {
            AtomicInteger getTableCalls = new AtomicInteger();
            registerBlockingJdbcMetadata(new CountDownLatch(1), new CountDownLatch(0), getTableCalls);
            String sql = "with recursive r as (with tbl0 as (select v1 from default_catalog.test.t0) "
                    + "select v1 from tbl0 union all select v1 + 1 from r where v1 < 3) select * from r";
            StatementBase stmt = UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(sql, connectContext);
            try (PlannerMetaLocker locker = new PlannerMetaLocker(connectContext, stmt)) {
                Assertions.assertFalse(locker.isEmpty(), "t0 has to be in the lock set");
                StatementPlanner.analyzeStatement(stmt, connectContext, locker);
            }
            Assertions.assertEquals(0, getTableCalls.get(), "the union's CTE was looked up as a JDBC table");
        });
    }

    /**
     * The pre-pass also walks analyzed statements, such as the INSERT a CTAS carries. There a reference to a recursive
     * CTE shares the definition's query, so walking into it goes round a cycle. A recursive member with a WITH
     * RECURSIVE of its own has the walk treat such a reference as a recursive CTE definition.
     */
    @Test
    public void testPrePassOverAnAnalyzedRecursiveCteEnds() throws Exception {
        String sql = "with recursive r as (select v1 from test.t0 union all "
                + "(with recursive x as (select 1 as m) select r.v1 + x.m from r, x where r.v1 < 3)) select * from r";
        StatementBase stmt = UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
        Assertions.assertDoesNotThrow(() -> new QueryAnalyzer(connectContext).analyzeExternalTablesOnly(stmt));
    }

    /**
     * The union that defines a recursive CTE can have a with clause of its own. Here the union's tbl0 CTE reads the
     * JDBC table tbl0, the CTE not being in scope in its own definition. The pre-pass has to walk the union's with
     * clause too, or the analyzer fetches that tbl0 holding t0's lock.
     */
    @Test
    public void testRecursiveCteUnionWithClauseFromExternalTableNotUnderLock() throws Exception {
        assertInJdbcDatabase(() -> {
            String sql = "with recursive r as (with tbl0 as (select * from tbl0) "
                    + "select * from tbl0 union all select * from tbl0) "
                    + "select * from default_catalog.test.t0 join r on true";
            AtomicBoolean locked = new AtomicBoolean(false);
            AtomicInteger getTableCallsUnderLock = new AtomicInteger();
            registerJdbcMetadata(new LockRecordingJDBCMetadata(jdbcProperties(), locked, getTableCallsUnderLock));
            StatementBase stmt = UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(sql, connectContext);
            PlannerMetaLocker locker = new PlannerMetaLocker(connectContext, stmt) {
                @Override
                public void lock() {
                    locked.set(true);
                }

                @Override
                public void unlock() {
                }
            };
            Assertions.assertFalse(locker.isEmpty(), "t0 has to be in the lock set");
            StatementPlanner.analyzeStatement(stmt, connectContext, locker);
            Assertions.assertTrue(locked.get());
            Assertions.assertEquals(0, getTableCallsUnderLock.get(), "connector metadata fetched under the lock");
        });
    }

    /** Replace the metadata of jdbc0 with one that counts getTable and blocks it until {@code allowReturn}. */
    private void registerBlockingJdbcMetadata(CountDownLatch started, CountDownLatch allowReturn,
                                              AtomicInteger getTableCalls) {
        registerJdbcMetadata(new BlockingJDBCMetadata(jdbcProperties(), started, allowReturn, getTableCalls));
    }

    private static void registerJdbcMetadata(MockedJDBCMetadata metadata) {
        MockedMetadataMgr metadataMgr = (MockedMetadataMgr) GlobalStateMgr.getCurrentState().getMetadataMgr();
        metadataMgr.registerMockedMetadata(MockedJDBCMetadata.MOCKED_JDBC_CATALOG_NAME, metadata);
    }

    private static Map<String, String> jdbcProperties() {
        Map<String, String> props = new HashMap<>();
        props.put(JDBCResource.TYPE, "jdbc");
        props.put(JDBCResource.DRIVER_CLASS, "org.mariadb.jdbc.Driver");
        props.put(JDBCResource.URI, "jdbc:mariadb://127.0.0.1:3306");
        props.put(JDBCResource.USER, "root");
        props.put(JDBCResource.PASSWORD, "123456");
        props.put(JDBCResource.CHECK_SUM, "xxxx");
        props.put(JDBCResource.DRIVER_URL, "xxxx");
        return props;
    }

    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    private void assertInJdbcDatabase(ThrowingRunnable body) throws Exception {
        String originalCatalog = connectContext.getCurrentCatalog();
        String originalDb = connectContext.getDatabase();
        try {
            connectContext.setCurrentCatalog(MockedJDBCMetadata.MOCKED_JDBC_CATALOG_NAME);
            connectContext.setDatabase(MockedJDBCMetadata.MOCKED_PARTITIONED_DB_NAME);
            body.run();
        } finally {
            connectContext.setCurrentCatalog(originalCatalog);
            connectContext.setDatabase(originalDb);
        }
    }

    @Test
    public void testMixedQueryNativeQueryMetadataNotUnderLock() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch allowReturn = new CountDownLatch(1);
        AtomicInteger getTableFromQueryCalls = new AtomicInteger();

        GlobalStateMgr gsm = GlobalStateMgr.getCurrentState();
        MockedMetadataMgr metadataMgr = (MockedMetadataMgr) gsm.getMetadataMgr();
        Map<String, String> props = new HashMap<>();
        props.put(JDBCResource.TYPE, "jdbc");
        props.put(JDBCResource.DRIVER_CLASS, "org.mariadb.jdbc.Driver");
        props.put(JDBCResource.URI, "jdbc:mariadb://127.0.0.1:3306");
        props.put(JDBCResource.USER, "root");
        props.put(JDBCResource.PASSWORD, "123456");
        props.put(JDBCResource.CHECK_SUM, "xxxx");
        props.put(JDBCResource.DRIVER_URL, "xxxx");
        BlockingJDBCQueryMetadata blocking =
                new BlockingJDBCQueryMetadata(props, started, allowReturn, getTableFromQueryCalls);
        metadataMgr.registerMockedMetadata(MockedJDBCMetadata.MOCKED_JDBC_CATALOG_NAME, blocking);

        String sql = "select * from t0 join table(jdbc0.native_query('select * from remote_table')) q on true";
        StatementBase stmt = UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(sql, connectContext);

        AtomicBoolean lockCalled = new AtomicBoolean(false);
        PlannerMetaLocker locker = new PlannerMetaLocker(connectContext, stmt) {
            @Override
            public void lock() {
                lockCalled.set(true);
            }

            @Override
            public void unlock() {
                // no-op
            }
        };

        AtomicBoolean finished = new AtomicBoolean(false);
        AtomicReference<Throwable> error = new AtomicReference<>();
        Thread t = new Thread(() -> {
            try {
                StatementPlanner.analyzeStatement(stmt, connectContext, locker);
                finished.set(true);
            } catch (Throwable t0) {
                error.set(t0);
            }
        });
        t.start();

        Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
        Assertions.assertFalse(lockCalled.get(),
                "Meta lock was acquired while JDBC native_query metadata was blocked.");

        allowReturn.countDown();
        t.join(TimeUnit.SECONDS.toMillis(20));

        if (error.get() != null) {
            throw new RuntimeException(error.get());
        }
        Assertions.assertTrue(finished.get());
        Assertions.assertTrue(lockCalled.get());
        Assertions.assertEquals(1, getTableFromQueryCalls.get(),
                "getTableFromQuery was called " + getTableFromQueryCalls.get() + " times, expected 1.");
    }

    @Test
    public void testInsertSelectMixedTablesWithBlockingExternal() throws Exception {
        // Test INSERT ... SELECT from external table to internal table
        // Verify: external metadata is fetched BEFORE acquiring meta lock (analyzeExternalTablesOnly path)
        // Verify: getTable is called only once (no duplicate calls)
        //
        // Note: Set runningUnitTest=false to test analyzeExternalTablesOnly path instead of deferredLock path
        boolean originalRunningUnitTest = FeConstants.runningUnitTest;
        try {
            FeConstants.runningUnitTest = false;

            CountDownLatch started = new CountDownLatch(1);
            CountDownLatch allowReturn = new CountDownLatch(1);
            AtomicInteger getTableCalls = new AtomicInteger();

            // Replace jdbc0 metadata with a blocking one
            GlobalStateMgr gsm = GlobalStateMgr.getCurrentState();
            MockedMetadataMgr metadataMgr = (MockedMetadataMgr) gsm.getMetadataMgr();
            Map<String, String> props = new HashMap<>();
            props.put(JDBCResource.TYPE, "jdbc");
            props.put(JDBCResource.DRIVER_CLASS, "org.mariadb.jdbc.Driver");
            props.put(JDBCResource.URI, "jdbc:mariadb://127.0.0.1:3306");
            props.put(JDBCResource.USER, "root");
            props.put(JDBCResource.PASSWORD, "123456");
            props.put(JDBCResource.CHECK_SUM, "xxxx");
            props.put(JDBCResource.DRIVER_URL, "xxxx");
            BlockingJDBCMetadata blocking =
                    new BlockingJDBCMetadata(props, started, allowReturn, getTableCalls);
            metadataMgr.registerMockedMetadata(MockedJDBCMetadata.MOCKED_JDBC_CATALOG_NAME, blocking);

            // Use INSERT with specific column names to avoid schema mismatch
            String sql = "insert into t0 (v1, v2) select a, b from jdbc0.partitioned_db0.tbl0";
            StatementBase stmt = UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(sql, connectContext);

            AtomicBoolean lockCalled = new AtomicBoolean(false);
            PlannerMetaLocker locker = new PlannerMetaLocker(connectContext, stmt) {
                @Override
                public void lock() {
                    lockCalled.set(true);
                }

                @Override
                public void unlock() {
                    // no-op
                }
            };

            AtomicBoolean finished = new AtomicBoolean(false);
            AtomicReference<Throwable> error = new AtomicReference<>();
            Thread t = new Thread(() -> {
                try {
                    StatementPlanner.analyzeStatement(stmt, connectContext, locker);
                    finished.set(true);
                } catch (Throwable t0) {
                    error.set(t0);
                }
            });
            t.start();

            // Wait for getTable to be called (external metadata fetch starts)
            Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
            // CRITICAL: While external metadata is blocked, we must NOT take meta lock
            Assertions.assertFalse(lockCalled.get(),
                    "Meta lock was acquired while external metadata was blocked! " +
                            "This indicates the fix is not working for INSERT ... SELECT.");

            allowReturn.countDown();
            t.join(TimeUnit.SECONDS.toMillis(20));

            if (error.get() != null) {
                throw new RuntimeException("INSERT ... SELECT failed: " + error.get().getMessage(), error.get());
            }
            Assertions.assertTrue(finished.get(), "INSERT ... SELECT did not finish");

            // CRITICAL: getTable must be called only once (pre-resolved, not called again during analysis)
            Assertions.assertEquals(1, getTableCalls.get(),
                    "getTable was called " + getTableCalls.get() + " times, expected 1. " +
                            "This indicates duplicate external metadata fetch.");
        } finally {
            FeConstants.runningUnitTest = originalRunningUnitTest;
        }
    }

    @Test
    public void testInsertSelectFilesystemRefreshNotUnderLock() throws Exception {
        CountDownLatch refreshStarted = new CountDownLatch(1);
        CountDownLatch allowRefresh = new CountDownLatch(1);
        AtomicInteger getTableCalls = new AtomicInteger();
        AtomicInteger refreshCalls = new AtomicInteger();

        GlobalStateMgr gsm = GlobalStateMgr.getCurrentState();
        MockedMetadataMgr metadataMgr = (MockedMetadataMgr) gsm.getMetadataMgr();
        metadataMgr.registerMockedMetadata(MockedHiveMetadata.MOCKED_HIVE_CATALOG_NAME,
                new BlockingRefreshHiveMetadata(refreshStarted, allowRefresh, getTableCalls, refreshCalls));

        String sql = "insert into t0 (v1, v2) select l_orderkey, l_partkey from hive0.tpch.lineitem";
        StatementBase stmt = UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(sql, connectContext);

        AtomicBoolean lockCalled = new AtomicBoolean(false);
        PlannerMetaLocker locker = new PlannerMetaLocker(connectContext, stmt) {
            @Override
            public void lock() {
                lockCalled.set(true);
            }

            @Override
            public void unlock() {
                // no-op
            }
        };

        AtomicBoolean finished = new AtomicBoolean(false);
        AtomicReference<Throwable> error = new AtomicReference<>();
        Thread t = new Thread(() -> {
            try {
                StatementPlanner.analyzeStatement(stmt, connectContext, locker);
                finished.set(true);
            } catch (Throwable t0) {
                error.set(t0);
            }
        });
        t.start();
        try {
            Assertions.assertTrue(refreshStarted.await(10, TimeUnit.SECONDS));
            Assertions.assertFalse(lockCalled.get(),
                    "Meta lock was acquired while filesystem external refresh was blocked.");
        } finally {
            allowRefresh.countDown();
            t.join(TimeUnit.SECONDS.toMillis(20));
            if (t.isAlive()) {
                t.interrupt();
                t.join(TimeUnit.SECONDS.toMillis(5));
            }
        }

        if (error.get() != null) {
            throw new RuntimeException("INSERT ... SELECT failed: " + error.get().getMessage(), error.get());
        }

        Assertions.assertFalse(t.isAlive(), "background analyze thread should exit after refresh is released");
        Assertions.assertTrue(finished.get(), "INSERT ... SELECT did not finish");
        Assertions.assertTrue(lockCalled.get(), "Meta lock was never acquired after refresh completed");
        Assertions.assertEquals(1, refreshCalls.get(), "filesystem external refresh should run exactly once");
        Assertions.assertEquals(2, getTableCalls.get(),
                "filesystem external table should be resolved before and after refresh, but not during locked analysis");
    }

    @Test
    public void testInsertSelectFilesystemRefreshFailurePropagatesError() throws Exception {
        AtomicInteger getTableCalls = new AtomicInteger();
        AtomicInteger refreshCalls = new AtomicInteger();

        GlobalStateMgr gsm = GlobalStateMgr.getCurrentState();
        MockedMetadataMgr metadataMgr = (MockedMetadataMgr) gsm.getMetadataMgr();
        metadataMgr.registerMockedMetadata(MockedHiveMetadata.MOCKED_HIVE_CATALOG_NAME,
                new FailingRefreshHiveMetadata(getTableCalls, refreshCalls));

        String sql = "insert into t0 (v1, v2) select l_orderkey, l_partkey from hive0.tpch.lineitem";
        StatementBase stmt = UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(sql, connectContext);

        Assertions.assertThrows(RuntimeException.class, () -> StatementPlanner.plan(stmt, connectContext));
        Assertions.assertEquals(1, refreshCalls.get(), "filesystem external refresh should still be attempted once");
        Assertions.assertEquals(1, getTableCalls.get(),
                "planner should stop after the first pre-lock resolution when refresh fails");
    }

    @Test
    public void testInsertSelectFilesystemRefreshDisabledSkipsRefresh() throws Exception {
        boolean originalValue = connectContext.getSessionVariable().isEnableInsertSelectExternalAutoRefresh();
        connectContext.getSessionVariable().setEnableInsertSelectExternalAutoRefresh(false);
        try {
            CountDownLatch refreshStarted = new CountDownLatch(1);
            CountDownLatch allowRefresh = new CountDownLatch(1);
            AtomicInteger getTableCalls = new AtomicInteger();
            AtomicInteger refreshCalls = new AtomicInteger();

            GlobalStateMgr gsm = GlobalStateMgr.getCurrentState();
            MockedMetadataMgr metadataMgr = (MockedMetadataMgr) gsm.getMetadataMgr();
            metadataMgr.registerMockedMetadata(MockedHiveMetadata.MOCKED_HIVE_CATALOG_NAME,
                    new BlockingRefreshHiveMetadata(refreshStarted, allowRefresh, getTableCalls, refreshCalls));

            String sql = "insert into t0 (v1, v2) select l_orderkey, l_partkey from hive0.tpch.lineitem";
            StatementBase stmt = UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(sql, connectContext);

            AtomicBoolean lockCalled = new AtomicBoolean(false);
            PlannerMetaLocker locker = new PlannerMetaLocker(connectContext, stmt) {
                @Override
                public void lock() {
                    lockCalled.set(true);
                }

                @Override
                public void unlock() {
                    // no-op
                }
            };

            Assertions.assertDoesNotThrow(() -> StatementPlanner.analyzeStatement(stmt, connectContext, locker));
            Assertions.assertEquals(0, refreshCalls.get(), "refresh should be skipped when auto refresh is disabled");
            Assertions.assertEquals(1, getTableCalls.get(), "external table should still be pre-resolved once");
            Assertions.assertFalse(refreshStarted.await(200, TimeUnit.MILLISECONDS),
                    "refresh should not have been triggered");
            Assertions.assertTrue(lockCalled.get(), "analyze should still acquire meta lock");
            allowRefresh.countDown();
        } finally {
            connectContext.getSessionVariable().setEnableInsertSelectExternalAutoRefresh(originalValue);
        }
    }

    @Test
    public void testInsertSelectFilesystemRefreshWithUnqualifiedExternalTable() throws Exception {
        String originalCatalog = connectContext.getCurrentCatalog();
        String originalDb = connectContext.getDatabase();
        try {
            connectContext.setCurrentCatalog(MockedHiveMetadata.MOCKED_HIVE_CATALOG_NAME);
            connectContext.setDatabase(MockedHiveMetadata.MOCKED_TPCH_DB_NAME);

            CountDownLatch refreshStarted = new CountDownLatch(1);
            CountDownLatch allowRefresh = new CountDownLatch(1);
            AtomicInteger getTableCalls = new AtomicInteger();
            AtomicInteger refreshCalls = new AtomicInteger();

            GlobalStateMgr gsm = GlobalStateMgr.getCurrentState();
            MockedMetadataMgr metadataMgr = (MockedMetadataMgr) gsm.getMetadataMgr();
            metadataMgr.registerMockedMetadata(MockedHiveMetadata.MOCKED_HIVE_CATALOG_NAME,
                    new BlockingRefreshHiveMetadata(refreshStarted, allowRefresh, getTableCalls, refreshCalls));

            String sql = "insert into default_catalog.test.t0 (v1, v2) select l_orderkey, l_partkey from lineitem";
            StatementBase stmt = UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(sql, connectContext);

            AtomicBoolean lockCalled = new AtomicBoolean(false);
            PlannerMetaLocker locker = new PlannerMetaLocker(connectContext, stmt) {
                @Override
                public void lock() {
                    lockCalled.set(true);
                }

                @Override
                public void unlock() {
                    // no-op
                }
            };

            AtomicBoolean finished = new AtomicBoolean(false);
            AtomicReference<Throwable> error = new AtomicReference<>();
            Thread t = new Thread(() -> {
                try {
                    StatementPlanner.analyzeStatement(stmt, connectContext, locker);
                    finished.set(true);
                } catch (Throwable t0) {
                    error.set(t0);
                }
            });
            t.start();
            try {
                Assertions.assertTrue(refreshStarted.await(10, TimeUnit.SECONDS));
                Assertions.assertFalse(lockCalled.get(),
                        "Meta lock was acquired while refreshing an unqualified external table.");
            } finally {
                allowRefresh.countDown();
                t.join(TimeUnit.SECONDS.toMillis(20));
                if (t.isAlive()) {
                    t.interrupt();
                    t.join(TimeUnit.SECONDS.toMillis(5));
                }
            }

            if (error.get() != null) {
                throw new RuntimeException("INSERT ... SELECT failed: " + error.get().getMessage(), error.get());
            }

            Assertions.assertFalse(t.isAlive(), "background analyze thread should exit after refresh is released");
            Assertions.assertTrue(finished.get(), "INSERT ... SELECT did not finish");
            Assertions.assertEquals(1, refreshCalls.get(), "unqualified external table should still refresh once");
            Assertions.assertEquals(2, getTableCalls.get(),
                    "unqualified external table should be resolved before and after refresh");
        } finally {
            connectContext.setCurrentCatalog(originalCatalog);
            connectContext.setDatabase(originalDb);
        }
    }

    @Test
    public void testNestedSubqueryWithSameNameCTE() throws Exception {
        // Test that CTE in nested subquery doesn't affect external table pre-resolution in outer query.
        // Scenario: Outer query uses external table "tbl0", nested subquery has CTE with same name "tbl0".
        // The external table should still be pre-resolved (not skipped due to CTE name collision).
        String sql = "select * from jdbc0.partitioned_db0.tbl0 t " +
                     "where exists (with tbl0 as (select * from t0) select * from tbl0)";
        StatementBase stmt = UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
        try {
            StatementPlanner.plan(stmt, connectContext);
            // Success: External table was correctly pre-resolved despite nested CTE having same name
        } catch (Exception e) {
            throw new RuntimeException("Nested subquery with same-name CTE test failed: " + e.getMessage(), e);
        }
    }

    @Test
    public void testNestedSubqueryCTEDoesNotPolluteOuterScope() throws Exception {
        // Test that CTE defined in WHERE clause subquery doesn't pollute outer scope.
        // This verifies the session-based approach works correctly.
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch allowReturn = new CountDownLatch(1);
        AtomicInteger getTableCalls = new AtomicInteger();

        // Replace jdbc0 metadata with a blocking one
        GlobalStateMgr gsm = GlobalStateMgr.getCurrentState();
        MockedMetadataMgr metadataMgr = (MockedMetadataMgr) gsm.getMetadataMgr();
        Map<String, String> props = new HashMap<>();
        props.put(JDBCResource.TYPE, "jdbc");
        props.put(JDBCResource.DRIVER_CLASS, "org.mariadb.jdbc.Driver");
        props.put(JDBCResource.URI, "jdbc:mariadb://127.0.0.1:3306");
        props.put(JDBCResource.USER, "root");
        props.put(JDBCResource.PASSWORD, "123456");
        props.put(JDBCResource.CHECK_SUM, "xxxx");
        props.put(JDBCResource.DRIVER_URL, "xxxx");
        BlockingJDBCMetadata blocking = new BlockingJDBCMetadata(props, started, allowReturn, getTableCalls);
        metadataMgr.registerMockedMetadata(MockedJDBCMetadata.MOCKED_JDBC_CATALOG_NAME, blocking);

        // Outer query uses external table "tbl0", nested subquery has CTE "tbl0"
        String sql = "select * from t0 join jdbc0.partitioned_db0.tbl0 on true " +
                     "where exists (with tbl0 as (select * from t0) select * from tbl0)";
        StatementBase stmt = UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(sql, connectContext);

        AtomicBoolean lockCalled = new AtomicBoolean(false);
        PlannerMetaLocker locker = new PlannerMetaLocker(connectContext, stmt) {
            @Override
            public void lock() {
                lockCalled.set(true);
            }

            @Override
            public void unlock() {
                // no-op
            }
        };

        AtomicBoolean finished = new AtomicBoolean(false);
        AtomicReference<Throwable> error = new AtomicReference<>();
        Thread t = new Thread(() -> {
            try {
                StatementPlanner.analyzeStatement(stmt, connectContext, locker);
                finished.set(true);
            } catch (Throwable t0) {
                error.set(t0);
            }
        });
        t.start();

        // Wait for getTable to be called
        Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
        // CRITICAL: While external metadata is blocked, we must NOT take meta lock
        Assertions.assertFalse(lockCalled.get(),
                "Meta lock was acquired while external metadata was blocked! " +
                        "This indicates CTE in nested subquery incorrectly prevented external table pre-resolution.");

        allowReturn.countDown();
        t.join(TimeUnit.SECONDS.toMillis(20));

        if (error.get() != null) {
            throw new RuntimeException(error.get());
        }
        Assertions.assertTrue(finished.get());
        Assertions.assertTrue(lockCalled.get());
        // Verify getTable was called only once (pre-resolved, not called again during analysis)
        Assertions.assertEquals(1, getTableCalls.get(),
                "getTable was called " + getTableCalls.get() + " times, expected 1. " +
                        "This indicates CTE scoping issue prevented proper pre-resolution.");
    }

    @Test
    public void testCteReferenceNotResolvedAsExternalTableInExternalCatalog() throws Exception {
        String originalCatalog = connectContext.getCurrentCatalog();
        String originalDb = connectContext.getDatabase();
        try {
            connectContext.setCurrentCatalog(MockedJDBCMetadata.MOCKED_JDBC_CATALOG_NAME);
            connectContext.setDatabase(MockedJDBCMetadata.MOCKED_PARTITIONED_DB_NAME);

            CountDownLatch started = new CountDownLatch(1);
            CountDownLatch allowReturn = new CountDownLatch(1);
            AtomicInteger getTableCalls = new AtomicInteger();

            // Replace jdbc0 metadata with a blocking one
            GlobalStateMgr gsm = GlobalStateMgr.getCurrentState();
            MockedMetadataMgr metadataMgr = (MockedMetadataMgr) gsm.getMetadataMgr();
            Map<String, String> props = new HashMap<>();
            props.put(JDBCResource.TYPE, "jdbc");
            props.put(JDBCResource.DRIVER_CLASS, "org.mariadb.jdbc.Driver");
            props.put(JDBCResource.URI, "jdbc:mariadb://127.0.0.1:3306");
            props.put(JDBCResource.USER, "root");
            props.put(JDBCResource.PASSWORD, "123456");
            props.put(JDBCResource.CHECK_SUM, "xxxx");
            props.put(JDBCResource.DRIVER_URL, "xxxx");
            BlockingJDBCMetadata blocking = new BlockingJDBCMetadata(props, started, allowReturn, getTableCalls);
            metadataMgr.registerMockedMetadata(MockedJDBCMetadata.MOCKED_JDBC_CATALOG_NAME, blocking);

            String sql = "with tbl0 as (select * from jdbc0.partitioned_db0.tbl0) " +
                         "select * from default_catalog.test.t0 join tbl0 on true";
            StatementBase stmt = UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(sql, connectContext);

            AtomicBoolean lockCalled = new AtomicBoolean(false);
            PlannerMetaLocker locker = new PlannerMetaLocker(connectContext, stmt) {
                @Override
                public void lock() {
                    lockCalled.set(true);
                }

                @Override
                public void unlock() {
                    // no-op
                }
            };

            AtomicBoolean finished = new AtomicBoolean(false);
            AtomicReference<Throwable> error = new AtomicReference<>();
            Thread t = new Thread(() -> {
                try {
                    StatementPlanner.analyzeStatement(stmt, connectContext, locker);
                    finished.set(true);
                } catch (Throwable t0) {
                    error.set(t0);
                }
            });
            t.start();

            // getTable should be called only for the CTE definition table, not for the CTE reference
            Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
            Assertions.assertFalse(lockCalled.get(), "Meta lock was acquired while external metadata was blocked.");

            allowReturn.countDown();
            t.join(TimeUnit.SECONDS.toMillis(20));

            if (error.get() != null) {
                throw new RuntimeException(error.get());
            }
            Assertions.assertTrue(finished.get());
            Assertions.assertTrue(lockCalled.get());
            Assertions.assertEquals(1, getTableCalls.get(),
                    "CTE reference was incorrectly resolved as external table.");
        } finally {
            connectContext.setCurrentCatalog(originalCatalog);
            connectContext.setDatabase(originalDb);
        }
    }
}
