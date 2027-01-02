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

package com.starrocks.http;

import com.google.common.collect.Lists;
import com.starrocks.authentication.AuthCredentials;
import com.starrocks.authentication.AuthenticationHandler;
import com.starrocks.authorization.AccessDeniedException;
import com.starrocks.authorization.PrivilegeType;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.catalog.View;
import com.starrocks.common.Config;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.GlobalVariable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.Authorizer;
import com.starrocks.type.IntegerType;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import okhttp3.Request;
import okhttp3.Response;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ShowDataActionTest extends StarRocksHttpTestCase {

    private static final String SHOW_DATA_URI = "/show_data";
    private static final String SHOW_DATA_DB_NAME = "showdatadb";
    private static final String SHOW_DATA_DB2_NAME = "showdatadb2";
    private static final String TABLE_NAME_1 = "ShowDataTable";
    private static final String TABLE_NAME_2 = "ShowDataTable2";
    private static final String VIEW_NAME = "ShowDataView";
    private static final String HIVE_TABLE_NAME = "ShowDataHiveTable";
    private static final String LOWERCASE_TABLE_NAME = "lowercasetable";

    private static final long DB1_TABLE1_SIZE = 1024000L;
    private static final long DB1_TABLE2_SIZE = 512000L;
    private static final long DB2_TABLE1_SIZE = 2048000L;

    private int savedHttpSlowRequestThresholdMs;
    private boolean savedEnableHttpAuth;
    private String savedMysqlServerVersion;
    private boolean savedEnableTableNameCaseInsensitive;

    private static OlapTable newOlapTable(long tableId, String name, long replicaDataSize) {
        OlapTable table = newTable(name, replicaDataSize);
        table.setId(tableId);
        table.getIndexNameToMetaId().remove("testIndex");
        table.getIndexNameToMetaId().put(name, testIndexId);
        return table;
    }

    @Override
    public void doSetUp() {
        savedHttpSlowRequestThresholdMs = Config.http_slow_request_threshold_ms;
        savedEnableHttpAuth = Config.enable_http_auth;
        savedMysqlServerVersion = Config.mysql_server_version;
        savedEnableTableNameCaseInsensitive = GlobalVariable.enableTableNameCaseInsensitive;

        Database db1 = new Database(1000 + testDbId, SHOW_DATA_DB_NAME);
        OlapTable table1 = newOlapTable(testTableId + 1, TABLE_NAME_1, DB1_TABLE1_SIZE);
        OlapTable table2 = newOlapTable(testTableId + 2, TABLE_NAME_2, DB1_TABLE2_SIZE);
        View view = new View(testTableId + 3, VIEW_NAME, Lists.newArrayList(new Column("k1", IntegerType.BIGINT)));
        Table hiveTable = new Table(testTableId + 5, HIVE_TABLE_NAME, Table.TableType.HIVE,
                Lists.newArrayList(new Column("k1", IntegerType.BIGINT)));
        db1.registerTableUnlocked(table1);
        db1.registerTableUnlocked(table2);
        db1.registerTableUnlocked(view);
        db1.registerTableUnlocked(hiveTable);

        Database db2 = new Database(1001 + testDbId, SHOW_DATA_DB2_NAME);
        OlapTable db2Table1 = newOlapTable(testTableId + 4, TABLE_NAME_1, DB2_TABLE1_SIZE);
        db2.registerTableUnlocked(db2Table1);

        ConcurrentHashMap<String, Database> fullNameToDb = GlobalStateMgr.getCurrentState()
                .getLocalMetastore().getFullNameToDb();
        fullNameToDb.put(SHOW_DATA_DB_NAME, db1);
        fullNameToDb.put(SHOW_DATA_DB2_NAME, db2);

        ConcurrentHashMap<Long, Database> idToDb = GlobalStateMgr.getCurrentState()
                .getLocalMetastore().getIdToDb();
        idToDb.put(db1.getId(), db1);
        idToDb.put(db2.getId(), db2);
    }

    @AfterEach
    @Override
    public void tearDown() {
        Config.http_slow_request_threshold_ms = savedHttpSlowRequestThresholdMs;
        Config.enable_http_auth = savedEnableHttpAuth;
        Config.mysql_server_version = savedMysqlServerVersion;
        GlobalVariable.enableTableNameCaseInsensitive = savedEnableTableNameCaseInsensitive;
    }

    private Response executeShowData(String query) throws IOException {
        Config.http_slow_request_threshold_ms = 0;
        Request request = new Request.Builder()
                .get()
                .addHeader("Authorization", rootAuth)
                .url(BASE_URL + "/api" + SHOW_DATA_URI + query)
                .build();
        return networkClient.newCall(request).execute();
    }

    @Test
    public void testGetShowData() throws IOException {
        try (Response response = executeShowData("?db=" + SHOW_DATA_DB_NAME)) {
            assertTrue(response.isSuccessful());
            assertEquals("text/plain; charset=UTF-8", response.header("Content-Type"));
            Assertions.assertNotNull(response.body());
            assertEquals("4608000", response.body().string());
        }
    }

    @Test
    public void testGetShowDataWithDbAndTable() throws IOException {
        try (Response response = executeShowData("?db=" + SHOW_DATA_DB_NAME + "&table=" + TABLE_NAME_1)) {
            assertTrue(response.isSuccessful());
            assertEquals("text/plain; charset=UTF-8", response.header("Content-Type"));
            Assertions.assertNotNull(response.body());
            assertEquals("3072000", response.body().string());
        }
    }

    @Test
    public void testGetShowDataWithMissingDb() throws IOException {
        try (Response response = executeShowData("?db=missing_db")) {
            assertEquals(404, response.code());
            assertEquals("text/plain; charset=UTF-8", response.header("Content-Type"));
            Assertions.assertNotNull(response.body());
            assertTrue(response.body().string().contains("database missing_db not found."));
        }
    }

    @Test
    public void testGetShowDataWithDbAndMissingTable() throws IOException {
        try (Response response = executeShowData("?db=" + SHOW_DATA_DB_NAME + "&table=missing_table")) {
            assertEquals(404, response.code());
            assertEquals("text/plain; charset=UTF-8", response.header("Content-Type"));
            Assertions.assertNotNull(response.body());
            assertTrue(response.body().string().contains("table missing_table not found."));
        }
    }

    @Test
    public void testGetShowDataWithTableOnly() throws IOException {
        try (Response response = executeShowData("?table=" + TABLE_NAME_1)) {
            assertTrue(response.isSuccessful());
            Assertions.assertNotNull(response.body());
            assertEquals("9216000", response.body().string());
        }
    }

    @Test
    public void testGetShowDataWithTableMatchingSingleDb() throws IOException {
        try (Response response = executeShowData("?table=" + TABLE_NAME_2)) {
            assertTrue(response.isSuccessful());
            Assertions.assertNotNull(response.body());
            assertEquals("1536000", response.body().string());
        }
    }

    @Test
    public void testGetShowDataWithMissingTableOnly() throws IOException {
        try (Response response = executeShowData("?table=missing_table")) {
            assertEquals(404, response.code());
            assertEquals("text/plain; charset=UTF-8", response.header("Content-Type"));
            Assertions.assertNotNull(response.body());
            assertTrue(response.body().string().contains("table missing_table not found."));
        }
    }

    @Test
    public void testGetShowDataWithEmptyParams() throws IOException {
        try (Response response = executeShowData("?db=&table=")) {
            assertTrue(response.isSuccessful());
            Assertions.assertNotNull(response.body());
            assertEquals("10752000", response.body().string());
        }
    }

    @Test
    public void testGetShowDataAllDbs() throws IOException {
        try (Response response = executeShowData("")) {
            assertTrue(response.isSuccessful());
            Assertions.assertNotNull(response.body());
            assertEquals("10752000", response.body().string());
        }
    }

    @Test
    public void testGetShowDataNonNativeView() throws IOException {
        try (Response response = executeShowData("?db=" + SHOW_DATA_DB_NAME + "&table=" + VIEW_NAME)) {
            assertTrue(response.isSuccessful());
            Assertions.assertNotNull(response.body());
            assertEquals("0", response.body().string());
        }
    }

    @Test
    public void testGetShowDataNonNativeTable() throws IOException {
        try (Response response = executeShowData("?db=" + SHOW_DATA_DB_NAME + "&table=" + HIVE_TABLE_NAME)) {
            assertTrue(response.isSuccessful());
            Assertions.assertNotNull(response.body());
            assertEquals("0", response.body().string());
        }
    }

    @Test
    public void testGetShowDataCaseInsensitiveTableName() throws IOException {
        Database db1 = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(SHOW_DATA_DB_NAME);
        OlapTable lowerTable = newOlapTable(testTableId + 6, LOWERCASE_TABLE_NAME, DB1_TABLE2_SIZE);
        db1.registerTableUnlocked(lowerTable);

        GlobalVariable.enableTableNameCaseInsensitive = true;
        try (Response response = executeShowData("?db=" + SHOW_DATA_DB_NAME + "&table=LowerCaseTable")) {
            assertTrue(response.isSuccessful());
            Assertions.assertNotNull(response.body());
            assertEquals("1536000", response.body().string());
        }
    }

    @Test
    public void testGetShowDataHttpAuthMissingOperate() throws IOException {
        Config.enable_http_auth = true;
        new MockUp<AuthenticationHandler>() {
            @Mock
            public UserIdentity authenticate(ConnectContext ctx, AuthCredentials cred) {
                UserIdentity user = UserIdentity.createAnalyzedUserIdentWithIp("alice", "%");
                ctx.setCurrentUserIdentity(user);
                ctx.setQualifiedUser("alice");
                return user;
            }
        };
        new MockUp<Authorizer>() {
            @Mock
            public void checkSystemAction(ConnectContext context, PrivilegeType privilegeType)
                    throws AccessDeniedException {
                if (privilegeType == PrivilegeType.OPERATE) {
                    throw new AccessDeniedException("Access denied; you need the OPERATE privilege");
                }
            }
        };

        try (Response response = executeShowData("?db=" + SHOW_DATA_DB_NAME)) {
            assertEquals(401, response.code());
            String contentType = response.header("Content-Type");
            assertTrue(contentType == null || !contentType.contains("text/plain"),
                    "401 JSON error response must not be labeled text/plain, got: " + contentType);
            Map<String, Object> body = parseResponseBody(response);
            assertEquals("FAILED", body.get("status"));
            assertTrue(String.valueOf(body.get("msg")).contains("OPERATE"));
        }
    }

    @Test
    public void testGetShowDataCaseInsensitiveDbAndTable() throws IOException {
        Database db1 = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(SHOW_DATA_DB_NAME);
        OlapTable lowerTable = newOlapTable(testTableId + 6, LOWERCASE_TABLE_NAME, DB1_TABLE2_SIZE);
        db1.registerTableUnlocked(lowerTable);

        GlobalVariable.enableTableNameCaseInsensitive = true;
        try (Response response = executeShowData("?db=SHOWDATADB&table=LowerCaseTable")) {
            assertTrue(response.isSuccessful());
            Assertions.assertNotNull(response.body());
            assertEquals("1536000", response.body().string());
        }
        try (Response response = executeShowData("?db=SHOWDATADB")) {
            assertTrue(response.isSuccessful());
            Assertions.assertNotNull(response.body());
            assertEquals("6144000", response.body().string());
        }
    }

    @Test
    public void testGetShowDataSystemDatabasesAndTables() throws IOException {
        try (Response response = executeShowData("?db=INFORMATION_SCHEMA&table=TABLES")) {
            assertTrue(response.isSuccessful());
            Assertions.assertNotNull(response.body());
            assertEquals("0", response.body().string());
        }
        try (Response response = executeShowData("?db=sys&table=FE_LOCKS")) {
            assertTrue(response.isSuccessful());
            Assertions.assertNotNull(response.body());
            assertEquals("0", response.body().string());
        }
        Config.mysql_server_version = "5.7.38";
        try (Response response = executeShowData("?db=information_schema&table=routines")) {
            assertTrue(response.isSuccessful());
            Assertions.assertNotNull(response.body());
            assertEquals("0", response.body().string());
        }
    }

    @Test
    public void testGetShowDataTableOnlySkipsSystemDatabases() throws IOException {
        try (Response response = executeShowData("?table=tables")) {
            assertEquals(404, response.code());
            assertEquals("text/plain; charset=UTF-8", response.header("Content-Type"));
            Assertions.assertNotNull(response.body());
            assertTrue(response.body().string().contains("table tables not found."));
        }
    }

    @Test
    public void testGetShowDataSwapWithToctouRetry() throws IOException {
        Database db1 = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(SHOW_DATA_DB_NAME);
        Table t1 = db1.getTable(TABLE_NAME_1);
        Table t2 = db1.getTable(TABLE_NAME_2);
        AtomicBoolean swapped = new AtomicBoolean(false);

        new MockUp<Locker>() {
            @Mock
            public boolean lockTableAndCheckDbExist(Invocation inv, Database db, long tableId, LockType lockType) {
                if (db.getId() == db1.getId() && tableId == t1.getId() && swapped.compareAndSet(false, true)) {
                    db1.dropTable(TABLE_NAME_1);
                    db1.dropTable(TABLE_NAME_2);
                    t1.setName(TABLE_NAME_2);
                    t2.setName(TABLE_NAME_1);
                    db1.registerTableUnlocked(t1);
                    db1.registerTableUnlocked(t2);
                }
                return inv.proceed();
            }
        };

        try (Response response = executeShowData("?db=" + SHOW_DATA_DB_NAME + "&table=" + TABLE_NAME_1)) {
            assertTrue(swapped.get());
            assertTrue(response.isSuccessful());
            Assertions.assertNotNull(response.body());
            assertEquals("1536000", response.body().string());
        }
    }

    @Test
    public void testGetShowDataBlocksConcurrentAlterTableRename() throws Exception {
        Database db1 = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(SHOW_DATA_DB_NAME);
        Table t1 = db1.getTable(TABLE_NAME_1);
        CountDownLatch renameHoldingLock = new CountDownLatch(1);
        CountDownLatch showDataWaiting = new CountDownLatch(1);
        CountDownLatch finishRename = new CountDownLatch(1);

        new MockUp<Locker>() {
            @Mock
            public boolean lockDatabaseAndCheckExist(Invocation inv, Database db, LockType lockType) {
                if (db.getId() == db1.getId() && lockType == LockType.READ) {
                    showDataWaiting.countDown();
                }
                return inv.proceed();
            }
        };

        AtomicReference<Throwable> renameError = new AtomicReference<>();
        Thread renameThread = new Thread(() -> {
            Locker renameLocker = new Locker();
            renameLocker.lockTableWithIntensiveDbLock(db1.getId(), t1.getId(), LockType.WRITE);
            try {
                db1.dropTable(TABLE_NAME_1);
                renameHoldingLock.countDown();
                finishRename.await(10, TimeUnit.SECONDS);
                t1.setName("ShowDataTableRenamed");
                db1.registerTableUnlocked(t1);
            } catch (Throwable t) {
                renameError.set(t);
            } finally {
                renameLocker.unLockTableWithIntensiveDbLock(db1.getId(), t1.getId(), LockType.WRITE);
            }
        });
        renameThread.start();
        try {
            assertTrue(renameHoldingLock.await(10, TimeUnit.SECONDS));
            CompletableFuture<Response> responseFuture = CompletableFuture.supplyAsync(() -> {
                try {
                    return executeShowData("?db=" + SHOW_DATA_DB_NAME);
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
            assertTrue(showDataWaiting.await(10, TimeUnit.SECONDS));
            Thread.sleep(100);
            assertFalse(responseFuture.isDone(),
                    "getDataSizeOfDatabase READ lock must wait while ALTER TABLE RENAME holds DB IX");
            finishRename.countDown();
            renameThread.join(10000);
            assertNull(renameError.get());
            try (Response response = responseFuture.get(10, TimeUnit.SECONDS)) {
                assertTrue(response.isSuccessful());
                Assertions.assertNotNull(response.body());
                assertEquals("4608000", response.body().string());
            }
        } finally {
            finishRename.countDown();
            renameThread.join(10000);
        }
    }

    @Test
    public void testGetShowDataDroppedDbMidRequest() throws IOException {
        Database db1 = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(SHOW_DATA_DB_NAME);
        db1.setExist(false);
        try (Response response = executeShowData("?db=" + SHOW_DATA_DB_NAME)) {
            assertEquals(404, response.code());
            assertEquals("text/plain; charset=UTF-8", response.header("Content-Type"));
            Assertions.assertNotNull(response.body());
            assertEquals("database " + SHOW_DATA_DB_NAME + " not found.", response.body().string());
        }
        try (Response response = executeShowData("?db=" + SHOW_DATA_DB_NAME + "&table=" + TABLE_NAME_1)) {
            assertEquals(404, response.code());
            assertEquals("text/plain; charset=UTF-8", response.header("Content-Type"));
            Assertions.assertNotNull(response.body());
            assertEquals("database " + SHOW_DATA_DB_NAME + " not found.", response.body().string());
        }

        new MockUp<Locker>() {
            @Mock
            public boolean lockTableAndCheckDbExist(Invocation inv, Database db, long tableId, LockType lockType) {
                if (db.getId() == db1.getId()) {
                    db1.setExist(false);
                }
                return inv.proceed();
            }
        };

        db1.setExist(true);
        try (Response response = executeShowData("?db=" + SHOW_DATA_DB_NAME)) {
            assertEquals(404, response.code());
            assertEquals("text/plain; charset=UTF-8", response.header("Content-Type"));
            Assertions.assertNotNull(response.body());
            assertEquals("database " + SHOW_DATA_DB_NAME + " not found.", response.body().string());
        }
        db1.setExist(true);
        try (Response response = executeShowData("?db=" + SHOW_DATA_DB_NAME + "&table=" + TABLE_NAME_1)) {
            assertEquals(404, response.code());
            assertEquals("text/plain; charset=UTF-8", response.header("Content-Type"));
            Assertions.assertNotNull(response.body());
            assertEquals("database " + SHOW_DATA_DB_NAME + " not found.", response.body().string());
        }
    }

    @Test
    public void testGetShowDataNegativeTableSizeNotConfusedWithNotFound() throws IOException {
        Database db1 = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(SHOW_DATA_DB_NAME);
        String negativeTableName = "NegativeSizeTable";
        OlapTable negativeTable = newOlapTable(testTableId + 7, negativeTableName, -1L);
        db1.registerTableUnlocked(negativeTable);

        try (Response response = executeShowData("?db=" + SHOW_DATA_DB_NAME + "&table=" + negativeTableName)) {
            assertTrue(response.isSuccessful());
            Assertions.assertNotNull(response.body());
            assertEquals("-3", response.body().string());
        }
        try (Response response = executeShowData("?table=" + negativeTableName)) {
            assertTrue(response.isSuccessful());
            Assertions.assertNotNull(response.body());
            assertEquals("-3", response.body().string());
        }
        try (Response response = executeShowData("?db=" + SHOW_DATA_DB_NAME)) {
            assertTrue(response.isSuccessful());
            Assertions.assertNotNull(response.body());
            assertEquals("4607997", response.body().string());
        }
    }
}
