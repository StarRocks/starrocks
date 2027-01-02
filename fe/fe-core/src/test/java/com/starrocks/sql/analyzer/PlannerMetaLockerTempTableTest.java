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

import com.starrocks.catalog.Database;
import com.starrocks.catalog.InternalCatalog;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.common.util.concurrent.lock.LockManager;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.plan.PlanTestBase;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

public class PlannerMetaLockerTempTableTest extends PlanTestBase {
    private static final String TABLE_DEFINITION = " (k int not null, v int) duplicate key(k) "
            + "distributed by hash(k) buckets 1 properties('replication_num'='1')";

    private static Table permanentTable(String name) {
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable("test", name);
        Assertions.assertNotNull(table);
        Assertions.assertFalse(table.isTemporaryTable());
        return table;
    }

    private static Table temporaryTable(ConnectContext session, String name) {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        Table table = GlobalStateMgr.getCurrentState().getMetadataMgr().getTemporaryTable(
                session.getSessionId(), InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME, db.getId(), name);
        Assertions.assertNotNull(table);
        Assertions.assertTrue(table.isTemporaryTable());
        return table;
    }

    private static void assertTableLock(ConnectContext session, String sql, Table expected, Table excluded,
                                        boolean analyze) throws Exception {
        StatementBase stmt = UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(sql, session);
        LockManager manager = GlobalStateMgr.getCurrentState().getLockManager();
        Locker owner = new Locker();
        Assertions.assertFalse(manager.isOwner(expected.getId(), owner, LockType.READ));
        try (PlannerMetaLocker locker = new PlannerMetaLocker(session, stmt)) {
            Assertions.assertTrue(locker.locksAll(List.of(expected)));
            if (excluded != null) {
                Assertions.assertNotEquals(expected.getId(), excluded.getId());
                Assertions.assertFalse(locker.locksAll(List.of(excluded)));
            }
            locker.lock();
            Assertions.assertTrue(manager.isOwner(expected.getId(), owner, LockType.READ));
            if (excluded != null) {
                Assertions.assertFalse(manager.isOwner(excluded.getId(), owner, LockType.READ));
            }
            if (analyze) {
                Analyzer.analyze(stmt, session);
            }
        }
        Assertions.assertFalse(manager.isOwner(expected.getId(), owner, LockType.READ));
    }

    private void assertStrictPlanning(String tableName) throws Exception {
        String oldMode = Config.lock_snapshot_copy_validation_mode;
        boolean oldUseDbLock = connectContext.getSessionVariable().isCboUseDBLock();
        try {
            Config.lock_snapshot_copy_validation_mode = "error";
            connectContext.getSessionVariable().setCboUseDBLock(false);
            // EXPLAIN plans the query without executing it or creating a view on a temporary table.
            Assertions.assertNotNull(getExecPlan("explain select count(*) from " + tableName));
        } finally {
            connectContext.getSessionVariable().setCboUseDBLock(oldUseDbLock);
            Config.lock_snapshot_copy_validation_mode = oldMode;
        }
    }

    @Test
    public void testTemporaryTableWithoutPermanentTable() throws Exception {
        String name = "planner_lock_tmp_only";
        try {
            starRocksAssert.withTemporaryTable("create temporary table " + name + TABLE_DEFINITION);
            Table temp = temporaryTable(connectContext, name);
            Assertions.assertNull(GlobalStateMgr.getCurrentState().getLocalMetastore().getTable("test", name));
            assertTableLock(connectContext, "select * from " + name, temp, null, true);
            assertTableLock(connectContext, "insert into " + name + " values (1, 2)", temp, null, false);
            assertStrictPlanning(name);
        } finally {
            starRocksAssert.dropTemporaryTable(name, true);
        }
    }

    @Test
    public void testTemporaryTableShadowsPermanentTable() throws Exception {
        String name = "planner_lock_shadow";
        starRocksAssert.withTable("create table " + name + TABLE_DEFINITION);
        try {
            Table permanent = permanentTable(name);
            starRocksAssert.withTemporaryTable("create temporary table " + name + TABLE_DEFINITION);
            Table temp = temporaryTable(connectContext, name);
            assertTableLock(connectContext, "select * from " + name, temp, permanent, true);
            assertTableLock(connectContext, "alter table " + name + " add column c int", temp, permanent, false);
            assertStrictPlanning(name);

            starRocksAssert.dropTemporaryTable(name, false);
            assertTableLock(connectContext, "select * from " + name, permanent, null, true);
            assertStrictPlanning(name);
        } finally {
            try {
                starRocksAssert.dropTemporaryTable(name, true);
            } finally {
                starRocksAssert.dropTable(name);
            }
        }
    }

    @Test
    public void testTemporaryTablesAreSessionScoped() throws Exception {
        String name = "planner_lock_session";
        ConnectContext originalContext = ConnectContext.get();
        try {
            starRocksAssert.withTemporaryTable("create temporary table " + name + TABLE_DEFINITION);
            Table first = temporaryTable(connectContext, name);
            ConnectContext other = UtFrameUtils.createDefaultCtx();
            StarRocksAssert otherAssert = new StarRocksAssert(other).useDatabase("test");
            try {
                otherAssert.withTemporaryTable("create temporary table " + name + TABLE_DEFINITION);
                Table second = temporaryTable(other, name);
                Assertions.assertNotEquals(connectContext.getSessionId(), other.getSessionId());
                assertTableLock(other, "select * from " + name, second, first, true);
                connectContext.setThreadLocalInfo();
                assertTableLock(connectContext, "select * from " + name, first, second, true);
            } finally {
                other.setThreadLocalInfo();
                otherAssert.dropTemporaryTable(name, true);
            }
        } finally {
            connectContext.setThreadLocalInfo();
            try {
                starRocksAssert.dropTemporaryTable(name, true);
            } finally {
                ConnectContext.set(originalContext);
            }
        }
    }

    @Test
    public void testDictMappingUsesPermanentTable() throws Exception {
        String name = "planner_lock_dict";
        starRocksAssert.withTable("create table " + name + " (k int not null, v int) primary key(k) "
                + "distributed by hash(k) buckets 1 properties('replication_num'='1')");
        try {
            Table permanent = permanentTable(name);
            starRocksAssert.withTemporaryTable("create temporary table " + name + TABLE_DEFINITION);
            Table temp = temporaryTable(connectContext, name);
            assertTableLock(connectContext,
                    "select dict_mapping('test." + name + "', cast(v1 as int), 'v') from t0",
                    permanent, temp, true);
        } finally {
            try {
                starRocksAssert.dropTemporaryTable(name, true);
            } finally {
                starRocksAssert.dropTable(name);
            }
        }
    }

    @Test
    public void testAlterViewUsesPermanentView() throws Exception {
        String name = "planner_lock_view";
        starRocksAssert.withView("create view " + name + " as select v1 from t0");
        try {
            Table view = permanentTable(name);
            starRocksAssert.withTemporaryTable("create temporary table " + name + TABLE_DEFINITION);
            Table temp = temporaryTable(connectContext, name);
            assertTableLock(connectContext, "select * from " + name, temp, view, true);
            assertTableLock(connectContext, "alter view " + name + " as select v1 from t0",
                    view, temp, true);
        } finally {
            try {
                starRocksAssert.dropTemporaryTable(name, true);
            } finally {
                starRocksAssert.dropView(name);
            }
        }
    }
}
