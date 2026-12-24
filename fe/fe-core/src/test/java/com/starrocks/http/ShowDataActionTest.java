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
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.View;
import com.starrocks.common.Config;
import com.starrocks.qe.GlobalVariable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.type.IntegerType;
import okhttp3.Request;
import okhttp3.Response;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
    private boolean savedEnableTableNameCaseInsensitive;

    private static OlapTable newOlapTable(long tableId, String name, long replicaDataSize) {
        OlapTable table = newTable(name, replicaDataSize);
        table.setId(tableId);
        return table;
    }

    @Override
    public void doSetUp() {
        savedHttpSlowRequestThresholdMs = Config.http_slow_request_threshold_ms;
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
}
