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

package com.starrocks.sql.plan;

import com.google.common.collect.Lists;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.MaterializedIndexMeta.SyncMvState;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.SyncMvDefinitionRecord;
import com.starrocks.catalog.Table;
import com.starrocks.common.LoadException;
import com.starrocks.load.BrokerFileGroup;
import com.starrocks.load.BrokerFileGroupAggInfo.FileGroupAggKey;
import com.starrocks.load.loadv2.SparkLoadJob;
import com.starrocks.load.loadv2.SparkLoadPendingTask;
import com.starrocks.load.streamload.StreamLoadInfo;
import com.starrocks.persist.OriginStatementInfo;
import com.starrocks.planner.DescriptorTable;
import com.starrocks.planner.OlapTableSink;
import com.starrocks.planner.SlotDescriptor;
import com.starrocks.planner.StreamLoadPlanner;
import com.starrocks.planner.TupleDescriptor;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.ShowExecutor;
import com.starrocks.qe.ShowResultSet;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.service.ExecuteEnv;
import com.starrocks.service.FrontendServiceImpl;
import com.starrocks.sql.LoadPlanner;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.DataDescription;
import com.starrocks.sql.ast.OriginStatement;
import com.starrocks.sql.ast.ShowStmt;
import com.starrocks.thrift.TFileFormatType;
import com.starrocks.thrift.TFileType;
import com.starrocks.thrift.TStatus;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TStreamLoadPutRequest;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.transaction.TransactionState;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** A synchronous MV that is not NORMAL is left out of queries; one that is unresolvable also stops loads. */
public class SyncMvStatusTest {
    private static final String DB = "sync_mv_status";
    private static final String PROPERTIES = " DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')";
    private static final String NOT_AVAILABLE =
            "Synchronous materialized view m1 is not available; see SHOW MATERIALIZED VIEWS";

    private static ConnectContext ctx;
    private static StarRocksAssert sr;
    private static GlobalStateMgr state;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        UtFrameUtils.stopBackgroundSchemaChangeHandler(60000);
        ctx = UtFrameUtils.createDefaultCtx();
        sr = new StarRocksAssert(ctx);
        sr.withDatabase(DB).useDatabase(DB);
        state = GlobalStateMgr.getCurrentState();
    }

    @AfterEach
    public void dropTables() {
        Database db = db();
        for (Table table : db.getTables()) {
            db.dropTable(table.getId());
        }
    }

    @Test
    public void testInsertRejected() throws Exception {
        OlapTable table = fixture();
        makeUnresolvable(table);

        String message = assertThrows(SemanticException.class,
                () -> UtFrameUtils.getPlanThriftString(ctx, "INSERT INTO t VALUES (1, 2, 'a')")).getMessage();
        assertTrue(message.contains("m1"), message);
        assertTrue(message.contains("unresolvable"), message);
    }

    @Test
    public void testStreamLoadRejected() throws Exception {
        OlapTable table = fixture();
        makeUnresolvable(table);

        StreamLoadInfo info = streamLoadInfo(beginTransaction(table, "sync_mv_status_stream"));
        String message = assertThrows(LoadException.class,
                () -> new StreamLoadPlanner(ctx, db(), table, info).plan(info.getId())).getMessage();
        assertTrue(message.contains("m1"), message);
        assertTrue(message.contains("unresolvable"), message);
    }

    // The stream load client gets the whole rejection.
    @Test
    public void testStreamLoadPutReturnsRejection() throws Exception {
        OlapTable table = fixture();
        makeUnresolvable(table);

        TStreamLoadPutRequest request = new TStreamLoadPutRequest();
        request.setDb(DB);
        request.setTbl("t");
        request.setUser("root");
        request.setTxnId(beginTransaction(table, "sync_mv_status_put"));
        request.setLoadId(new TUniqueId(4, 5));
        request.setFileType(TFileType.FILE_STREAM);
        request.setFormatType(TFileFormatType.FORMAT_CSV_PLAIN);
        TStatus status = new FrontendServiceImpl(ExecuteEnv.getInstance()).streamLoadPut(request).getStatus();
        assertEquals(TStatusCode.ANALYSIS_ERROR, status.getStatus_code());
        assertEquals(List.of("Cannot load into table t: synchronous materialized view m1 is unresolvable: "
                + mv(table, "m1").getSyncMvStatus().reason() + ". Drop the materialized view to resume loading."),
                status.getError_msgs());
    }

    @Test
    public void testLoadPlannerRejected() throws Exception {
        OlapTable table = fixture();
        makeUnresolvable(table);

        long txnId = beginTransaction(table, "sync_mv_status_load");
        StreamLoadInfo info = streamLoadInfo(txnId);
        LoadPlanner planner = new LoadPlanner(1, info.getId(), txnId, db().getId(), DB, table, false, "UTC", false, ctx,
                null, 0, 0, false, 1, info.getColumnExprDescs(), info);
        String message = assertThrows(SemanticException.class, planner::plan).getMessage();
        assertTrue(message.contains("m1"), message);
        assertTrue(message.contains("unresolvable"), message);
    }

    @Test
    public void testSparkLoadRejected() throws Exception {
        OlapTable table = fixture();
        makeUnresolvable(table);

        SparkLoadJob job = new SparkLoadJob(db().getId(), "sync_mv_status_spark", null,
                new OriginStatement("LOAD LABEL sync_mv_status_spark", 0));
        DataDescription description = new DataDescription("t", null, Lists.newArrayList("a.txt"), null, null, null,
                null, false, null);
        SparkLoadPendingTask task = new SparkLoadPendingTask(job,
                Map.of(new FileGroupAggKey(table.getId(), null), List.of(new BrokerFileGroup(description))), null, null);
        String message = assertThrows(LoadException.class, task::init).getMessage();
        assertTrue(message.contains("m1"), message);
        assertTrue(message.contains("unresolvable"), message);
    }

    @Test
    public void testDictionarySchemaUnaffected() throws Exception {
        OlapTable table = fixture();
        makeUnresolvable(table);

        DescriptorTable descTable = new DescriptorTable();
        TupleDescriptor tuple = descTable.createTupleDescriptor("DstTable");
        for (Column column : table.getFullSchema()) {
            SlotDescriptor slot = descTable.addSlotDescriptor(tuple);
            slot.setIsMaterialized(true);
            slot.setColumn(column);
            slot.setIsNullable(column.isAllowNull());
        }
        descTable.computeMemLayout();
        assertDoesNotThrow(() -> OlapTableSink.createSchema(db().getId(), table, tuple, null));
    }

    @Test
    public void testDropStillWorks() throws Exception {
        OlapTable table = fixture();
        makeUnresolvable(table);
        sr.ddl("DROP MATERIALIZED VIEW m1");
        assertNull(table.getIndexMetaIdByName("m1"));

        sr.withTable("CREATE TABLE t2 (k INT, v INT, w VARCHAR(100)) DUPLICATE KEY(k)" + PROPERTIES);
        OlapTable t2 = (OlapTable) db().getTable("t2");
        sr.withMaterializedView("CREATE MATERIALIZED VIEW m1 AS SELECT k, v + 1 AS x FROM t2");
        makeUnresolvable(t2, "m1", "CREATE MATERIALIZED VIEW m1 AS SELECT k, missing + 1 AS x FROM t2");
        sr.alterTable("ALTER TABLE t2 DROP ROLLUP m1");
        assertNull(t2.getIndexMetaIdByName("m1"));
    }

    @Test
    public void testRewriteExcluded() throws Exception {
        OlapTable table = fixture();
        assertTrue(plan("SELECT k, v + 1 FROM t").contains("rollup: m1"));
        makeUnresolvable(table);

        assertFalse(plan("SELECT k, v + 1 FROM t").contains("rollup: m1"));
        assertTrue(plan("SELECT k, sum(v) FROM t GROUP BY k").contains("rollup: m2"));
    }

    @Test
    public void testAggregateRewriteExcluded() throws Exception {
        OlapTable table = fixture();
        assertTrue(plan("SELECT k, sum(v) FROM t GROUP BY k").contains("rollup: m2"));
        makeUnresolvable(table, "m2", "CREATE MATERIALIZED VIEW m2 AS SELECT k, sum(missing) FROM t GROUP BY k");

        assertFalse(plan("SELECT k, sum(v) FROM t GROUP BY k").contains("rollup: m2"));
    }

    @Test
    public void testDirectReadRejected() throws Exception {
        OlapTable table = fixture();
        makeUnresolvable(table);

        String message = assertThrows(SemanticException.class, () -> plan("SELECT * FROM m1 [_SYNC_MV_]"))
                .getDetailMsg();
        assertEquals(NOT_AVAILABLE, message);
        assertFalse(message.contains(mv(table, "m1").getSyncMvStatus().reason()), message);
    }

    @Test
    public void testShowInactive() throws Exception {
        OlapTable table = fixture();
        makeUnresolvable(table);

        assertInactive(mv(table, "m1").getSyncMvStatus().reason());
    }

    @Test
    public void testDefinitionChanged() throws Exception {
        OlapTable table = fixture();
        MaterializedIndexMeta meta = mv(table, "m1");
        meta.setSyncMvRecord(new SyncMvDefinitionRecord(meta.getSyncMvRecord().getSqlMode(), Map.of("mv_x", "INT")));
        table.resolveSyncMvDefinition(meta.getIndexMetaId());
        MaterializedIndexMeta.SyncMvStatus status = mv(table, "m1").getSyncMvStatus();
        assertEquals(SyncMvState.DEFINITION_CHANGED, status.state());

        assertFalse(UtFrameUtils.getPlanThriftString(ctx, "INSERT INTO t VALUES (1, 2, 'a')").isEmpty());
        assertFalse(plan("SELECT k, v + 1 FROM t").contains("rollup: m1"));
        assertEquals(NOT_AVAILABLE, assertThrows(SemanticException.class,
                () -> plan("SELECT * FROM m1 [_SYNC_MV_]")).getDetailMsg());
        assertInactive(status.reason());
    }

    private static OlapTable fixture() throws Exception {
        sr.withTable("CREATE TABLE t (k INT, v INT, w VARCHAR(100)) DUPLICATE KEY(k)" + PROPERTIES);
        OlapTable table = (OlapTable) db().getTable("t");
        sr.withMaterializedView("CREATE MATERIALIZED VIEW m1 AS SELECT k, v + 1 AS x FROM t");
        sr.withMaterializedView("CREATE MATERIALIZED VIEW m2 AS SELECT k, sum(v) FROM t GROUP BY k");
        assertEquals(SyncMvState.NORMAL, mv(table, "m1").getSyncMvStatus().state());
        assertEquals(SyncMvState.NORMAL, mv(table, "m2").getSyncMvStatus().state());
        return table;
    }

    // The statement now reads a column the table does not have. The rewrite text is kept: with a definition record,
    // resolve reads only the statement.
    private static void makeUnresolvable(OlapTable table, String mvName, String statement) {
        MaterializedIndexMeta meta = mv(table, mvName);
        meta.setDefineStmt(new OriginStatementInfo(statement, 0));
        table.resolveSyncMvDefinition(meta.getIndexMetaId());
        assertEquals(SyncMvState.UNRESOLVABLE, mv(table, mvName).getSyncMvStatus().state());
    }

    private static void makeUnresolvable(OlapTable table) {
        makeUnresolvable(table, "m1", "CREATE MATERIALIZED VIEW m1 AS SELECT k, missing + 1 AS x FROM t");
    }

    private static void assertInactive(String reason) throws Exception {
        ShowResultSet show = ShowExecutor.execute((ShowStmt) UtFrameUtils.parseStmtWithNewParser(
                "SHOW MATERIALIZED VIEWS", ctx), ctx);
        List<String> m1 = row(show, "m1");
        assertEquals("false", m1.get(indexOf(show, "is_active")));
        assertEquals(reason, m1.get(indexOf(show, "inactive_reason")));
        List<String> m2 = row(show, "m2");
        assertEquals("true", m2.get(indexOf(show, "is_active")));
    }

    private static List<String> row(ShowResultSet show, String name) {
        int nameIndex = indexOf(show, "name");
        return show.getResultRows().stream().filter(row -> row.get(nameIndex).equals(name)).findFirst().orElseThrow();
    }

    private static int indexOf(ShowResultSet show, String columnName) {
        List<Column> columns = show.getMetaData().getColumns();
        for (int i = 0; i < columns.size(); i++) {
            if (columns.get(i).getName().equalsIgnoreCase(columnName)) {
                return i;
            }
        }
        throw new AssertionError(columnName);
    }

    private static long beginTransaction(OlapTable table, String label) throws Exception {
        return state.getGlobalTransactionMgr().beginTransaction(db().getId(), List.of(table.getId()), label,
                new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.BE, "127.0.0.1"),
                TransactionState.LoadJobSourceType.BACKEND_STREAMING, 600);
    }

    private static StreamLoadInfo streamLoadInfo(long txnId) throws Exception {
        TStreamLoadPutRequest request = new TStreamLoadPutRequest();
        request.setTxnId(txnId);
        request.setLoadId(new TUniqueId(2, 3));
        request.setFileType(TFileType.FILE_STREAM);
        request.setFormatType(TFileFormatType.FORMAT_CSV_PLAIN);
        return StreamLoadInfo.fromTStreamLoadPutRequest(request, db());
    }

    private static String plan(String sql) throws Exception {
        return UtFrameUtils.getFragmentPlan(ctx, sql);
    }

    private static MaterializedIndexMeta mv(OlapTable table, String name) {
        return table.getIndexMetaByMetaId(table.getIndexMetaIdByName(name));
    }

    private static Database db() {
        return state.getLocalMetastore().getDb(DB);
    }
}
