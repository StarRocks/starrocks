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

package com.starrocks.lake.delete;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.MaterializedIndex.IndexExtState;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.catalog.Tablet;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReportException;
import com.starrocks.common.FeConstants;
import com.starrocks.load.MultiDeleteInfo;
import com.starrocks.proto.BinaryPredicatePB;
import com.starrocks.proto.DeleteDataRequest;
import com.starrocks.proto.DeleteDataResponse;
import com.starrocks.proto.DeletePredicatePB;
import com.starrocks.proto.InPredicatePB;
import com.starrocks.proto.IsNullPredicatePB;
import com.starrocks.proto.TableSchemaKeyPB;
import com.starrocks.qe.ConnectContext;
import com.starrocks.rpc.BrpcProxy;
import com.starrocks.rpc.LakeService;
import com.starrocks.rpc.LakeServiceWithMetrics;
import com.starrocks.rpc.RpcException;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.ast.DeleteStmt;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.transaction.DatabaseTransactionMgr;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.TabletCommitInfo;
import com.starrocks.transaction.TabletFailInfo;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.TransactionStatus;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicReference;

public class LakeDeleteJobTest {

    @BeforeAll
    public static void beforeClass() {
        FeConstants.runningUnitTest = true;
        UtFrameUtils.createMinStarRocksCluster(true, RunMode.SHARED_DATA);
        GlobalStateMgr.getCurrentState().getTabletStatMgr().setStop();
        GlobalStateMgr.getCurrentState().getStarMgrMetaSyncer().setStop();
        SystemInfoService systemInfoService = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
        for (ComputeNode node : systemInfoService.getBackends()) {
            node.setAlive(true);
        }
        for (ComputeNode node : systemInfoService.getComputeNodes()) {
            node.setAlive(true);
        }
    }

    @Test
    public void testDeleteConditionsColumnIdAfterRename(@Mocked LakeService lakeService) {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ctx.setThreadLocalInfo();
        StarRocksAssert starRocksAssert = new StarRocksAssert(ctx);
        TableName tblName = new TableName("test", "dup_table");
        String createTableSql = "CREATE TABLE " + tblName + " (colName String) DUPLICATE KEY(colName) " +
                "DISTRIBUTED BY HASH(colName) BUCKETS 1 " + "PROPERTIES('replication_num' = '1');";

        // create test.dup_table
        Assertions.assertDoesNotThrow(() -> starRocksAssert.withDatabase(tblName.getDb()).withTable(createTableSql));
        // rename column colName to colNameNew
        Assertions.assertDoesNotThrow(
                () -> starRocksAssert.alterTable("ALTER TABLE " + tblName + " RENAME COLUMN colName TO colNameNew;"));

        // A single DELETE statement to cover all the possible predicates, may not be reasonable in reality.
        // Expect the delete condition to use columnId instead of logical name
        String deleteSql =
                "DELETE FROM " + tblName + " WHERE colNameNew = 'a' AND colNameNew IS NOT NULL AND colNameNew IN ('a');";
        DeleteStmt deleteStmt;
        try {
            deleteStmt = (DeleteStmt) UtFrameUtils.parseStmtWithNewParser(deleteSql, ctx);
        } catch (Exception e) {
            Assertions.fail("Don't expect exception: " + e.getMessage());
            return;
        }

        Table table = starRocksAssert.getTable(tblName.getDb(), tblName.getTbl());
        Assertions.assertNotNull(table);
        Column col = table.getColumn("colNameNew");
        Assertions.assertNotNull(col);
        Assertions.assertEquals("colNameNew", col.getName());
        Assertions.assertEquals("colName", col.getColumnId().getId());

        // Simulate one tablet failed, our purpose is to verify the request only.
        // return a failed response to fail the job so that the following commit() will be skipped.
        DeleteDataResponse response = new DeleteDataResponse();
        response.failedTablets = List.of(1002L);

        AtomicReference<DeleteDataRequest> capturedRequest = new AtomicReference<>();
        LakeServiceWithMetrics wrappedLakeService = new LakeServiceWithMetrics(lakeService);
        // Avoid directly mocking the LakeService, which is implemented by BrpcProxy reflection proxy.
        new MockUp<LakeServiceWithMetrics>() {
            @Mock
            Future<DeleteDataResponse> deleteData(DeleteDataRequest request) {
                capturedRequest.set(request);
                return CompletableFuture.completedFuture(response);
            }
        };

        new MockUp<BrpcProxy>() {
            @Mock
            public LakeService getLakeService(String host, int port) throws RpcException {
                return wrappedLakeService;
            }
        };
        DdlException exception = Assertions.assertThrows(DdlException.class,
                () -> GlobalStateMgr.getCurrentState().getDeleteMgr().process(deleteStmt));
        Assertions.assertEquals("Failed to execute delete. failed tablet num: 1", exception.getMessage());

        Assertions.assertNotNull(capturedRequest.get());
        DeletePredicatePB deletePredicate = capturedRequest.get().getDeletePredicate();

        // colNameNew = 'a'
        Assertions.assertEquals(1, deletePredicate.getBinaryPredicates().size());
        BinaryPredicatePB binaryPredicatePB = deletePredicate.getBinaryPredicates().get(0);
        Assertions.assertEquals("colName", binaryPredicatePB.getColumnName());
        Assertions.assertEquals("=", binaryPredicatePB.getOp());
        Assertions.assertEquals("a", binaryPredicatePB.getValue());

        // colNameNew IS NOT NULL
        Assertions.assertEquals(1, deletePredicate.getIsNullPredicates().size());
        IsNullPredicatePB isNullPredicatePB = deletePredicate.getIsNullPredicates().get(0);
        Assertions.assertEquals("colName", isNullPredicatePB.getColumnName());
        Assertions.assertTrue(isNullPredicatePB.isIsNotNull());

        // colNameNew IN ('a')
        Assertions.assertEquals(1, deletePredicate.getInPredicates().size());
        InPredicatePB inPredicatePB = deletePredicate.getInPredicates().get(0);
        Assertions.assertEquals("colName", inPredicatePB.getColumnName());
        Assertions.assertFalse(inPredicatePB.isIsNotIn());
        Assertions.assertEquals(List.of("a"), inPredicatePB.getValues());
    }

    @Test
    public void testDeleteDataRequestContainsSchemaKey(@Mocked LakeService lakeService) {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ctx.setThreadLocalInfo();
        StarRocksAssert starRocksAssert = new StarRocksAssert(ctx);
        TableName tblName = new TableName("test", "schema_key_table");
        String createTableSql = "CREATE TABLE " + tblName + " (id INT, name String) DUPLICATE KEY(id) " +
                "DISTRIBUTED BY HASH(id) BUCKETS 1 " + "PROPERTIES('replication_num' = '1');";

        // create test.schema_key_table
        Assertions.assertDoesNotThrow(() -> starRocksAssert.withDatabase(tblName.getDb()).withTable(createTableSql));

        // Get table and database to verify schema key values
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(tblName.getDb());
        Assertions.assertNotNull(db);
        Table table = starRocksAssert.getTable(tblName.getDb(), tblName.getTbl());
        Assertions.assertNotNull(table);
        Assertions.assertInstanceOf(OlapTable.class, table);
        OlapTable olapTable = (OlapTable) table;
        long expectedDbId = db.getId();
        long expectedTableId = olapTable.getId();
        long expectedSchemaId = olapTable.getIndexMetaByMetaId(olapTable.getBaseIndexMetaId()).getSchemaId();

        // Execute DELETE statement
        String deleteSql = "DELETE FROM " + tblName + " WHERE id = 1;";
        DeleteStmt deleteStmt;
        try {
            deleteStmt = (DeleteStmt) UtFrameUtils.parseStmtWithNewParser(deleteSql, ctx);
        } catch (Exception e) {
            Assertions.fail("Don't expect exception: " + e.getMessage());
            return;
        }

        // Simulate one tablet failed, our purpose is to verify the request only.
        // return a failed response to fail the job so that the following commit() will be skipped.
        DeleteDataResponse response = new DeleteDataResponse();
        response.failedTablets = List.of(1002L);

        AtomicReference<DeleteDataRequest> capturedRequest = new AtomicReference<>();
        LakeServiceWithMetrics wrappedLakeService = new LakeServiceWithMetrics(lakeService);
        // Avoid directly mocking the LakeService, which is implemented by BrpcProxy reflection proxy.
        new MockUp<LakeServiceWithMetrics>() {
            @Mock
            Future<DeleteDataResponse> deleteData(DeleteDataRequest request) {
                capturedRequest.set(request);
                return CompletableFuture.completedFuture(response);
            }
        };

        new MockUp<BrpcProxy>() {
            @Mock
            public LakeService getLakeService(String host, int port) throws RpcException {
                return wrappedLakeService;
            }
        };

        DdlException exception = Assertions.assertThrows(DdlException.class,
                () -> GlobalStateMgr.getCurrentState().getDeleteMgr().process(deleteStmt));
        Assertions.assertEquals("Failed to execute delete. failed tablet num: 1", exception.getMessage());

        // Verify DeleteDataRequest contains schemaKey
        Assertions.assertNotNull(capturedRequest.get(), "DeleteDataRequest should be captured");
        DeleteDataRequest request = capturedRequest.get();

        // Verify schemaKey is present
        Assertions.assertNotNull(request.getSchemaKey(), "DeleteDataRequest should contain schemaKey");
        TableSchemaKeyPB schemaKey = request.getSchemaKey();
        Assertions.assertNotNull(schemaKey, "schemaKey should not be null");

        // Verify schemaKey values are correct
        Assertions.assertEquals(expectedDbId, schemaKey.getDbId(),
                "schemaKey.dbId should match database ID");
        Assertions.assertEquals(expectedTableId, schemaKey.getTableId(),
                "schemaKey.tableId should match table ID");
        Assertions.assertEquals(expectedSchemaId, schemaKey.getSchemaId(),
                "schemaKey.schemaId should match schema ID from base index meta");
    }

    @Test
    public void testDeleteDataRequestUsesSchemaKeyOfTabletIndex(@Mocked LakeService lakeService) throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ctx.setThreadLocalInfo();
        StarRocksAssert starRocksAssert = new StarRocksAssert(ctx);
        TableName tblName = new TableName("test", "schema_key_rollup_table");
        String createTableSql = "CREATE TABLE " + tblName + " (k1 INT, k2 INT, v1 BIGINT) DUPLICATE KEY(k1, k2) " +
                "DISTRIBUTED BY HASH(k1) BUCKETS 2 ROLLUP (r1 (k1, v1)) PROPERTIES('replication_num' = '1');";
        Assertions.assertDoesNotThrow(() -> starRocksAssert.withDatabase(tblName.getDb()).withTable(createTableSql));
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(tblName.getDb());
        OlapTable olapTable = (OlapTable) starRocksAssert.getTable(tblName.getDb(), tblName.getTbl());

        // A fast ADD COLUMN gives the base index a new schema id and leaves the rollup on its own.
        olapTable.getIndexMetaByMetaId(olapTable.getBaseIndexMetaId())
                .setSchemaId(GlobalStateMgr.getCurrentState().getNextId());

        Map<Long, Long> expectedTabletToSchemaId = new HashMap<>();
        Set<Long> indexSchemaIds = new HashSet<>();
        for (PhysicalPartition partition : olapTable.getPhysicalPartitions()) {
            for (MaterializedIndex index : partition.getLatestMaterializedIndices(IndexExtState.VISIBLE)) {
                long schemaId = olapTable.getIndexMetaByMetaId(index.getMetaId()).getSchemaId();
                indexSchemaIds.add(schemaId);
                for (Tablet tablet : index.getTablets()) {
                    expectedTabletToSchemaId.put(tablet.getId(), schemaId);
                }
            }
        }
        Assertions.assertEquals(2, indexSchemaIds.size());
        Assertions.assertEquals(4, expectedTabletToSchemaId.size());

        DeleteStmt deleteStmt = (DeleteStmt) UtFrameUtils.parseStmtWithNewParser(
                "DELETE FROM " + tblName + " WHERE k1 = 1;", ctx);

        // Fail the job after every request is sent so that the following commit() is skipped.
        DeleteDataResponse response = new DeleteDataResponse();
        response.failedTablets = List.of(1002L);
        List<DeleteDataRequest> requests = new CopyOnWriteArrayList<>();
        LakeServiceWithMetrics wrappedLakeService = new LakeServiceWithMetrics(lakeService);
        new MockUp<LakeServiceWithMetrics>() {
            @Mock
            Future<DeleteDataResponse> deleteData(DeleteDataRequest request) {
                requests.add(request);
                return CompletableFuture.completedFuture(response);
            }
        };
        new MockUp<BrpcProxy>() {
            @Mock
            public LakeService getLakeService(String host, int port) throws RpcException {
                return wrappedLakeService;
            }
        };

        Assertions.assertThrows(DdlException.class,
                () -> GlobalStateMgr.getCurrentState().getDeleteMgr().process(deleteStmt));

        Map<Long, Long> sentTabletToSchemaId = new HashMap<>();
        for (DeleteDataRequest request : requests) {
            TableSchemaKeyPB schemaKey = request.getSchemaKey();
            Assertions.assertEquals(db.getId(), schemaKey.getDbId());
            Assertions.assertEquals(olapTable.getId(), schemaKey.getTableId());
            for (long tabletId : request.tabletIds) {
                Assertions.assertNull(sentTabletToSchemaId.put(tabletId, schemaKey.getSchemaId()),
                        "tablet " + tabletId + " was sent more than once");
            }
        }
        Assertions.assertEquals(expectedTabletToSchemaId, sentTabletToSchemaId);
    }

    @Test
    public void testIndexNotInSchemaSnapshotFailsTheDelete(@Mocked LakeService lakeService) throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ctx.setThreadLocalInfo();
        StarRocksAssert starRocksAssert = new StarRocksAssert(ctx);
        TableName tblName = new TableName("test", "schema_snapshot_rollup_table");
        String createTableSql = "CREATE TABLE " + tblName + " (k1 INT, k2 INT, v1 BIGINT) DUPLICATE KEY(k1, k2) " +
                "DISTRIBUTED BY HASH(k1) BUCKETS 1 ROLLUP (r1 (k1, v1)) PROPERTIES('replication_num' = '1');";
        Assertions.assertDoesNotThrow(() -> starRocksAssert.withDatabase(tblName.getDb()).withTable(createTableSql));
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(tblName.getDb());
        OlapTable olapTable = (OlapTable) starRocksAssert.getTable(tblName.getDb(), tblName.getTbl());
        DeleteStmt deleteStmt = (DeleteStmt) UtFrameUtils.parseStmtWithNewParser(
                "DELETE FROM " + tblName + " WHERE k1 = 1;", ctx);

        List<DeleteDataRequest> requests = new CopyOnWriteArrayList<>();
        LakeServiceWithMetrics wrappedLakeService = new LakeServiceWithMetrics(lakeService);
        new MockUp<LakeServiceWithMetrics>() {
            @Mock
            Future<DeleteDataResponse> deleteData(DeleteDataRequest request) {
                requests.add(request);
                return CompletableFuture.completedFuture(new DeleteDataResponse());
            }
        };
        new MockUp<BrpcProxy>() {
            @Mock
            public LakeService getLakeService(String host, int port) throws RpcException {
                return wrappedLakeService;
            }
        };

        String label = "delete_schema_snapshot_" + System.nanoTime();
        long jobId = GlobalStateMgr.getCurrentState().getNextId();
        long txnId = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().beginTransaction(db.getId(),
                List.of(olapTable.getId()), label, null,
                new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, "127.0.0.1"),
                TransactionState.LoadJobSourceType.DELETE, jobId, Config.stream_load_default_timeout_second,
                WarehouseManager.DEFAULT_RESOURCE);
        long baseIndexMetaId = olapTable.getBaseIndexMetaId();
        // The rollup is missing from the snapshot, as if it had become visible after the predicate was validated.
        Map<Long, Long> snapshot = Map.of(baseIndexMetaId,
                olapTable.getIndexMetaByMetaId(baseIndexMetaId).getSchemaId());
        LakeDeleteJob deleteJob = new LakeDeleteJob(jobId, txnId, label, snapshot,
                new MultiDeleteInfo(db.getId(), olapTable.getId(), olapTable.getName(), List.of("k1 EQ \"1\"")),
                WarehouseManager.DEFAULT_RESOURCE);
        deleteJob.setDeleteConditions(deleteStmt.getDeleteConditions());

        DdlException exception = Assertions.assertThrows(DdlException.class,
                () -> deleteJob.run(deleteStmt, db, olapTable, new ArrayList<>(olapTable.getPartitions())));
        Assertions.assertTrue(exception.getMessage().contains("was added after the delete started"),
                exception.getMessage());
        Assertions.assertTrue(requests.isEmpty(), "no tablet may receive the predicate");
        Assertions.assertEquals(TransactionStatus.ABORTED, GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                .getTransactionState(db.getId(), txnId).getTransactionStatus());
    }

    @Test
    public void testAbortTransactionWhenCommitLockTimesOut(@Mocked LakeService lakeService) throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ctx.setThreadLocalInfo();
        StarRocksAssert starRocksAssert = new StarRocksAssert(ctx);
        TableName tblName = new TableName("test", "commit_lock_timeout_table");
        String createTableSql = "CREATE TABLE " + tblName + " (id INT, name String) DUPLICATE KEY(id) " +
                "DISTRIBUTED BY HASH(id) BUCKETS 1 " + "PROPERTIES('replication_num' = '1');";
        Assertions.assertDoesNotThrow(() -> starRocksAssert.withDatabase(tblName.getDb()).withTable(createTableSql));
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(tblName.getDb());
        DeleteStmt deleteStmt = (DeleteStmt) UtFrameUtils.parseStmtWithNewParser(
                "DELETE FROM " + tblName + " WHERE id = 1;", ctx);

        // The CN deletes successfully, then the commit cannot get the table lock in time.
        LakeServiceWithMetrics wrappedLakeService = new LakeServiceWithMetrics(lakeService);
        new MockUp<LakeServiceWithMetrics>() {
            @Mock
            Future<DeleteDataResponse> deleteData(DeleteDataRequest request) {
                return CompletableFuture.completedFuture(new DeleteDataResponse());
            }
        };
        new MockUp<BrpcProxy>() {
            @Mock
            public LakeService getLakeService(String host, int port) throws RpcException {
                return wrappedLakeService;
            }
        };
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public boolean commitAndPublishTransaction(Database db, long transactionId,
                                                       List<TabletCommitInfo> tabletCommitInfos,
                                                       List<TabletFailInfo> tabletFailInfos, long timeoutMillis) {
                throw ErrorReportException.report(ErrorCode.ERR_LOCK_ERROR,
                        "get database write lock timeout, database=" + db.getFullName() + ", timeout=30000ms");
            }
        };

        DatabaseTransactionMgr txnMgr =
                GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getDatabaseTransactionMgr(db.getId());
        int runningBefore = txnMgr.getRunningTxnNums();
        Exception exception = Assertions.assertThrows(Exception.class,
                () -> GlobalStateMgr.getCurrentState().getDeleteMgr().process(deleteStmt));
        Assertions.assertTrue(exception.getMessage().contains("lock timeout"), exception.getMessage());
        // The failed delete must not leave its transaction PREPARED until it times out.
        Assertions.assertEquals(runningBefore, txnMgr.getRunningTxnNums());
    }
}
