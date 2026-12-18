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

import com.starrocks.common.StarRocksException;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.metric.MetricRepo;
import com.starrocks.planner.PlanFragment;
import com.starrocks.planner.ScanNode;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.ConnectScheduler;
import com.starrocks.qe.DefaultCoordinator;
import com.starrocks.qe.RowBatch;
import com.starrocks.server.CatalogMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.service.ExecuteEnv;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.thrift.TDescriptorTable;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import okhttp3.Call;
import okhttp3.Connection;
import okhttp3.EventListener;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;
import org.awaitility.Awaitility;
import org.json.JSONObject;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer.MethodName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@TestMethodOrder(MethodName.class)
public class ExecuteSqlActionTest extends StarRocksHttpTestCase {
    private static final String QUERY_EXECUTE_API = "/api/v1/catalogs/default_catalog/sql";
    private static final UUID QUERY_ID = UUID.fromString("12345678-1234-5678-9abc-def012345678");

    @BeforeEach
    @Override
    public void setUp() throws Exception {
        setUpWithCatalog();
        Awaitility.await().atMost(5, TimeUnit.SECONDS)
                .until(() -> GlobalStateMgr.getCurrentState().getMetadataMgr()
                        .getDb(new ConnectContext(), "default_catalog", DB_NAME) != null);
    }

    @Override
    protected void doSetUp() throws Exception {
        MetricRepo.init();
        ExecuteEnv.setup();
    }

    @Test
    public void test1ExecuteSqlSuccess() throws Exception {
        mockQueryId();
        RequestBody body =
                RequestBody.create(JSON, "{ \"query\" :  \"kill 1\" }");

        Request request = new Request.Builder()
                .get()
                .addHeader("Authorization", rootAuth)
                .url(BASE_URL + QUERY_EXECUTE_API)
                .post(body)
                .build();
        Response response = networkClient.newCall(request).execute();

        String respStr = Objects.requireNonNull(response.body()).string();
        String expected = "";
        Assertions.assertEquals(respStr, expected);

        body = RequestBody.create(JSON, "{ \"query\" :  \"show catalogs\" }");
        request = new Request.Builder()
                .get()
                .addHeader("Authorization", rootAuth)
                .url(BASE_URL + QUERY_EXECUTE_API)
                .post(body)
                .build();

        response = networkClient.newCall(request).execute();

        Assertions.assertEquals(QUERY_ID.toString(), response.header(BaseResponse.HEADER_QUERY_ID));
        respStr = Objects.requireNonNull(response.body()).string();
        expected =
                "{\"meta\":[{\"name\":\"Catalog\",\"type\":\"varchar(256)\"},{\"name\":\"Type\",\"type\":\"varchar(20)\"}," +
                        "{\"name\":\"Comment\",\"type\":\"varchar(30)\"}]," +
                        "\"data\":[{\"Catalog\":\"default_catalog\",\"Type\":\"Internal\"," +
                        "\"Comment\":\"An internal catalog contains this cluster's self-managed tables.\"}]," +
                        "\"statistics\":{\"scanRows\":0,\"scanBytes\":0,\"returnRows\":1}}";
        Assertions.assertEquals(respStr, expected);

        body = RequestBody.create(JSON,
                "{ \"query\" :  \" explain select * from " + DB_NAME + "." + TABLE_NAME + ";\" }");
        request = new Request.Builder()
                .get()
                .addHeader("Authorization", rootAuth)
                .url(BASE_URL + QUERY_EXECUTE_API)
                .post(body)
                .build();
        response = networkClient.newCall(request).execute();
        respStr = Objects.requireNonNull(response.body()).string();
        expected = "{\"explain\":\"PLAN FRAGMENT 0\\n OUTPUT EXPRS:1: k1 | 2: k2\\n " +
                " PARTITION: RANDOM\\n\\n  RESULT SINK\\n\\n  0:OlapScanNode\\n  " +
                "   TABLE: testTbl\\n     PREAGGREGATION: OFF. Reason: None aggregate function\\n   " +
                "  partitions=1/1\\n     rollup: testIndex\\n     tabletRatio=1/1\\n     " +
                "tabletList=400\\n     cardinality=1\\n     avgRowSize=2.0\\n\"}";
        Assertions.assertEquals(respStr, expected);
    }

    @Test
    public void test2ExecuteSqlFail() throws IOException {
        mockQueryId();
        RequestBody body =
                RequestBody.create(JSON, "{ \"query\": \" \" }");

        Request request = new Request.Builder()
                .get()
                .addHeader("Authorization", rootAuth)
                .url(BASE_URL + QUERY_EXECUTE_API)
                .post(body)
                .build();
        Response response = networkClient.newCall(request).execute();

        String respStr = Objects.requireNonNull(response.body()).string();
        Assertions.assertEquals(500, response.code());
        Assertions.assertEquals(QUERY_ID.toString(), response.header(BaseResponse.HEADER_QUERY_ID));
        JSONObject jsonObject = new JSONObject(respStr);
        Assertions.assertEquals("FAILED", jsonObject.get("status").toString());
        Assertions.assertEquals("\"query can not be empty\"", jsonObject.get("msg").toString());

        body = RequestBody.create(JSON, "{ \"query\" :  \" desc " + DB_NAME + "." + TABLE_NAME + ";" +
                "select 1" + "  \" }");
        request = new Request.Builder()
                .get()
                .addHeader("Authorization", rootAuth)
                .url(BASE_URL + QUERY_EXECUTE_API)
                .post(body)
                .build();
        response = networkClient.newCall(request).execute();
        respStr = Objects.requireNonNull(response.body()).string();
        jsonObject = new JSONObject(respStr);
        Assertions.assertEquals("FAILED", jsonObject.get("status").toString());
        Assertions.assertEquals("http query does not support execute multiple query", jsonObject.get("msg").toString());

        body = RequestBody.create(JSON, "{ \"sql\" :  \" desc " + DB_NAME + "." + TABLE_NAME + " \"");
        request = new Request.Builder()
                .get()
                .addHeader("Authorization", rootAuth)
                .url(BASE_URL + QUERY_EXECUTE_API)
                .post(body)
                .build();
        response = networkClient.newCall(request).execute();
        respStr = Objects.requireNonNull(response.body()).string();
        jsonObject = new JSONObject(respStr);
        Assertions.assertEquals("FAILED", jsonObject.get("status").toString());
        Assertions.assertEquals("malformed json [ { \"sql\" :  \" desc testDb.testTbl \" ]",
                jsonObject.get("message").toString());

        body = RequestBody.create(JSON, "{ \"query\" :  \" drop table " + DB_NAME + "." + TABLE_NAME + " \" }");
        request = new Request.Builder()
                .get()
                .addHeader("Authorization", rootAuth)
                .url(BASE_URL + QUERY_EXECUTE_API)
                .post(body)
                .build();
        response = networkClient.newCall(request).execute();
        respStr = Objects.requireNonNull(response.body()).string();
        jsonObject = new JSONObject(respStr);
        Assertions.assertEquals("FAILED", jsonObject.get("status").toString());
        Assertions.assertEquals("http query only support SELECT, SHOW, EXPLAIN, DESC, KILL statement",
                jsonObject.get("msg").toString());

        body = RequestBody.create(JSON, "{ \"query\" :  \" select;\" }");
        request = new Request.Builder()
                .get()
                .addHeader("Authorization", rootAuth)
                .url(BASE_URL + QUERY_EXECUTE_API)
                .post(body)
                .build();
        response = networkClient.newCall(request).execute();
        respStr = Objects.requireNonNull(response.body()).string();
        jsonObject = new JSONObject(respStr);
        Assertions.assertEquals("FAILED", jsonObject.get("status").toString());
        Assertions.assertEquals(
                "Getting syntax error at line 1, column 7. Detail message: Unexpected input ';'," +
                        " the most similar input is {a legal identifier}.",
                jsonObject.get("msg").toString());

        body = RequestBody.create(JSON, "{ \"query\" :  \" select 1;\" }");
        request = new Request.Builder()
                .get()
                .url(BASE_URL + QUERY_EXECUTE_API)
                .post(body)
                .build();
        response = networkClient.newCall(request).execute();
        respStr = Objects.requireNonNull(response.body()).string();
        jsonObject = new JSONObject(respStr);
        Assertions.assertEquals("FAILED", jsonObject.get("status").toString());
        Assertions.assertEquals("Need auth information.",
                jsonObject.get("msg").toString());

        body = RequestBody.create(JSON, "{ \"query\" :  \" select 1;\", \"sessionVariables\":{\"timeout\":\"10\"}}");
        request = new Request.Builder()
                .get()
                .addHeader("Authorization", rootAuth)
                .url(BASE_URL + QUERY_EXECUTE_API)
                .post(body)
                .build();
        response = networkClient.newCall(request).execute();
        respStr = Objects.requireNonNull(response.body()).string();
        jsonObject = new JSONObject(respStr);
        Assertions.assertEquals("FAILED", jsonObject.get("status").toString());
        Assertions.assertTrue(jsonObject.get("msg").toString().contains("Unknown system variable"));

        body = RequestBody.create(JSON, "{ \"query\" : \"select missing_column from " + DB_NAME + "." + TABLE_NAME + "\" }");
        request = new Request.Builder()
                .addHeader("Authorization", rootAuth)
                .url(BASE_URL + QUERY_EXECUTE_API)
                .post(body)
                .build();
        response = networkClient.newCall(request).execute();
        respStr = Objects.requireNonNull(response.body()).string();
        Assertions.assertEquals(500, response.code());
        Assertions.assertEquals(QUERY_ID.toString(), response.header(BaseResponse.HEADER_QUERY_ID));
        Assertions.assertTrue(respStr.contains("missing_column"));
    }

    private void mockQueryId() {
        new MockUp<UUIDUtil>() {
            @Mock
            public UUID genUUID() {
                return QUERY_ID;
            }
        };
    }

    @Test
    public void testQueryIdChangesBetweenErrorResponses() throws IOException {
        RequestBody body = RequestBody.create(JSON, "{ \"query\": \" \" }");
        Request request = new Request.Builder()
                .addHeader("Authorization", rootAuth)
                .url(BASE_URL + QUERY_EXECUTE_API)
                .post(body)
                .build();

        Response first = networkClient.newCall(request).execute();
        Assertions.assertEquals(500, first.code());
        String firstQueryId = first.header(BaseResponse.HEADER_QUERY_ID);
        Assertions.assertNotNull(firstQueryId);
        Assertions.assertEquals(firstQueryId, UUID.fromString(firstQueryId).toString());
        Objects.requireNonNull(first.body()).close();

        Response second = networkClient.newCall(request).execute();
        Assertions.assertEquals(500, second.code());
        String secondQueryId = second.header(BaseResponse.HEADER_QUERY_ID);
        Assertions.assertNotNull(secondQueryId);
        Assertions.assertEquals(secondQueryId, UUID.fromString(secondQueryId).toString());
        Assertions.assertNotEquals(firstQueryId, secondQueryId);
        Objects.requireNonNull(second.body()).close();
    }

    @Test
    public void testPlanningErrorOnReusedConnection(@Mocked DefaultCoordinator coordinator) throws Exception {
        mockQueryCoordinator(coordinator);
        RowBatch batch = new RowBatch();
        batch.setEos(true);
        new Expectations() {
            {
                coordinator.getNext();
                result = batch;
            }
        };

        List<Connection> connections = new ArrayList<>();
        OkHttpClient client = networkClient.newBuilder()
                .retryOnConnectionFailure(false)
                .callTimeout(10, TimeUnit.SECONDS)
                .eventListener(new EventListener() {
                    @Override
                    public void connectionAcquired(Call call, Connection connection) {
                        connections.add(connection);
                    }
                })
                .build();
        try {
            int connectionId;
            try (Response response = client.newCall(sqlRequest("select 1")).execute()) {
                Assertions.assertEquals(200, response.code());
                String body = Objects.requireNonNull(response.body()).string();
                connectionId = new JSONObject(body.split("\n", 2)[0]).getInt("connectionId");
                Assertions.assertTrue(body.contains("\"statistics\""));
            }

            String missingTable = DB_NAME + ".missing_table";
            try (Response response = client.newCall(sqlRequest("select * from " + missingTable)).execute()) {
                Assertions.assertEquals(500, response.code());
                JSONObject body = new JSONObject(Objects.requireNonNull(response.body()).string());
                Assertions.assertEquals("FAILED", body.getString("status"));
                Assertions.assertEquals("1", body.getString("code"));
                Assertions.assertTrue(body.getString("msg").contains("Unknown table '" + missingTable + "'"));
                Assertions.assertEquals(body.getString("msg"), body.getString("message"));
            }

            // A complete response after the error proves the connection is still usable.
            try (Response response = client.newCall(sqlRequest("select 1")).execute()) {
                Assertions.assertEquals(200, response.code());
                String body = Objects.requireNonNull(response.body()).string();
                Assertions.assertEquals(connectionId, new JSONObject(body.split("\n", 2)[0]).getInt("connectionId"));
                Assertions.assertTrue(body.contains("\"statistics\""));
            }
            Assertions.assertEquals(3, connections.size());
            Assertions.assertSame(connections.get(0), connections.get(1), "The error must use the original connection");
            Assertions.assertSame(connections.get(0), connections.get(2), "The error must not force a new connection");
        } finally {
            client.connectionPool().evictAll();
        }
    }

    @Test
    public void testSessionVariablesApplyOnlyToTheirRequest() throws Exception {
        List<Connection> connections = new ArrayList<>();
        OkHttpClient client = connectionTrackingClient(connections);
        try {
            Assertions.assertEquals("7", showQueryTimeout(client, "{\"query_timeout\":\"7\"}"));
            Assertions.assertEquals(defaultQueryTimeout(), showQueryTimeout(client, null));
            Assertions.assertEquals(2, connections.size());
            Assertions.assertSame(connections.get(0), connections.get(1), "Both requests must use one connection");
        } finally {
            client.connectionPool().evictAll();
        }
    }

    @Test
    public void testFailedRequestSessionVariablesDoNotLeak() throws Exception {
        List<Connection> connections = new ArrayList<>();
        OkHttpClient client = connectionTrackingClient(connections);
        try {
            // query_timeout is applied before the unknown variable fails the request.
            Request failing = sqlRequest("select 1", "{\"query_timeout\":\"7\",\"no_such_variable\":\"1\"}");
            try (Response response = client.newCall(failing).execute()) {
                Assertions.assertEquals(500, response.code());
                String msg = new JSONObject(Objects.requireNonNull(response.body()).string()).getString("msg");
                Assertions.assertTrue(msg.contains("Unknown system variable"), msg);
            }
            Assertions.assertEquals(defaultQueryTimeout(), showQueryTimeout(client, null));
            Assertions.assertEquals(2, connections.size());
            Assertions.assertSame(connections.get(0), connections.get(1), "Both requests must use one connection");
        } finally {
            client.connectionPool().evictAll();
        }
    }

    @Test
    public void testOnlyOutputResultRawAppliesOnlyToItsRequest(@Mocked DefaultCoordinator coordinator) throws Exception {
        mockQueryCoordinator(coordinator);
        RowBatch batch = new RowBatch();
        batch.setEos(true);
        new Expectations() {
            {
                coordinator.getNext();
                result = batch;
            }
        };

        List<Connection> connections = new ArrayList<>();
        OkHttpClient client = connectionTrackingClient(connections);
        String rawQuery = new JSONObject().put("query", "select 1").put("onlyOutputResultRaw", true).toString();
        try {
            try (Response response = client.newCall(sqlRequest("select 1").newBuilder()
                    .post(RequestBody.create(JSON, rawQuery)).build()).execute()) {
                Assertions.assertEquals(200, response.code());
                String body = Objects.requireNonNull(response.body()).string();
                Assertions.assertTrue(body.startsWith("{\"meta\":"), body);
                Assertions.assertFalse(body.contains("\"statistics\""), body);
            }
            try (Response response = client.newCall(sqlRequest("select 1")).execute()) {
                Assertions.assertEquals(200, response.code());
                String body = Objects.requireNonNull(response.body()).string();
                new JSONObject(body.split("\n", 2)[0]).getInt("connectionId");
                Assertions.assertTrue(body.contains("\"statistics\""), body);
            }
            Assertions.assertEquals(2, connections.size());
            Assertions.assertSame(connections.get(0), connections.get(1), "Both requests must use one connection");
        } finally {
            client.connectionPool().evictAll();
        }
    }

    @Test
    public void testRequestRunsInTheCatalogOfItsUrl() throws Exception {
        String catalog = "hive_catalog";
        CatalogMgr catalogMgr = GlobalStateMgr.getCurrentState().getCatalogMgr();
        // SHOW VARIABLES reads no catalog metadata, so the catalog only has to exist.
        new Expectations(catalogMgr) {
            {
                catalogMgr.catalogExists(catalog);
                result = true;
            }
        };
        String api = "/api/v1/catalogs/" + catalog + "/sql";
        Assertions.assertEquals(catalog, showVariable(networkClient, api, "catalog", "{\"query_timeout\":\"7\"}"));
        Assertions.assertEquals(catalog, showVariable(networkClient, api, "catalog", null));
    }

    @Test
    public void testStreamingErrorClosesConnection(@Mocked DefaultCoordinator coordinator) throws Exception {
        mockQueryCoordinator(coordinator);
        new Expectations() {
            {
                coordinator.getNext();
                result = new StarRocksException("test streaming failure");
            }
        };

        OkHttpClient client = networkClient.newBuilder()
                .retryOnConnectionFailure(false)
                .callTimeout(10, TimeUnit.SECONDS)
                .build();
        try (Response response = client.newCall(sqlRequest("select 1")).execute()) {
            Assertions.assertEquals(200, response.code(), "The streaming response has already started");
            IOException error = Assertions.assertThrows(IOException.class,
                    () -> Objects.requireNonNull(response.body()).string());
            Assertions.assertFalse(error instanceof InterruptedIOException, "The connection must close without timing out");
        } finally {
            client.connectionPool().evictAll();
        }
    }

    private Request sqlRequest(String sql) {
        return new Request.Builder()
                .addHeader("Authorization", rootAuth)
                .url(BASE_URL + QUERY_EXECUTE_API)
                .post(RequestBody.create(JSON, new JSONObject().put("query", sql).toString()))
                .build();
    }

    // sessionVariables is a JSON object literal, so the test controls the order the server applies them in.
    private Request sqlRequest(String sql, String sessionVariables) {
        String body = "{\"query\":" + JSONObject.quote(sql) + ",\"sessionVariables\":" + sessionVariables + "}";
        return sqlRequest(sql).newBuilder().post(RequestBody.create(JSON, body)).build();
    }

    // Records the connection each call uses, so a test can check that its requests shared one.
    private OkHttpClient connectionTrackingClient(List<Connection> connections) {
        return networkClient.newBuilder()
                .retryOnConnectionFailure(false)
                .callTimeout(10, TimeUnit.SECONDS)
                .eventListener(new EventListener() {
                    @Override
                    public void connectionAcquired(Call call, Connection connection) {
                        connections.add(connection);
                    }
                })
                .build();
    }

    private String showQueryTimeout(OkHttpClient client, String sessionVariables) throws IOException {
        return showVariable(client, QUERY_EXECUTE_API, "query_timeout", sessionVariables);
    }

    private String showVariable(OkHttpClient client, String api, String variable, String sessionVariables)
            throws IOException {
        String sql = "show variables like '" + variable + "'";
        Request request = sessionVariables == null ? sqlRequest(sql) : sqlRequest(sql, sessionVariables);
        try (Response response = client.newCall(request.newBuilder().url(BASE_URL + api).build()).execute()) {
            String body = Objects.requireNonNull(response.body()).string();
            Assertions.assertEquals(200, response.code(), body);
            return new JSONObject(body).getJSONArray("data").getJSONObject(0).getString("Value");
        }
    }

    private String defaultQueryTimeout() {
        return String.valueOf(GlobalStateMgr.getCurrentState().getVariableMgr().getDefaultSessionVariable().getQueryTimeoutS());
    }

    private void mockQueryCoordinator(DefaultCoordinator coordinator) {
        new MockUp<DefaultCoordinator.Factory>() {
            @Mock
            public DefaultCoordinator createQueryScheduler(ConnectContext context, List<PlanFragment> fragments,
                                                           List<ScanNode> scanNodes, TDescriptorTable descTable,
                                                           ExecPlan plan) {
                return coordinator;
            }
        };
    }

    @Test
    public void testConnectionIdExhaustionReturnsServiceUnavailable() throws Exception {
        ExecuteEnv executeEnv = ExecuteEnv.getInstance();
        ConnectScheduler originalScheduler = executeEnv.getScheduler();
        ConnectScheduler exhaustedScheduler = mock(ConnectScheduler.class);
        when(exhaustedScheduler.getNextConnectionId()).thenThrow(
                new ConnectScheduler.ConnectionIdExhaustedException("No available connection ID"));
        Deencapsulation.setField(executeEnv, "scheduler", exhaustedScheduler);
        try {
            RequestBody body = RequestBody.create(JSON, "{ \"query\" : \"select 1\" }");
            Request request = new Request.Builder()
                    .get()
                    .addHeader("Authorization", rootAuth)
                    .url(BASE_URL + QUERY_EXECUTE_API)
                    .post(body)
                    .build();

            Response response = networkClient.newCall(request).execute();
            String responseBody = Objects.requireNonNull(response.body()).string();
            Assertions.assertEquals(503, response.code());
            Assertions.assertTrue(responseBody.contains("No available connection ID"));
            String queryId = response.header(BaseResponse.HEADER_QUERY_ID);
            Assertions.assertNotNull(queryId);
            Assertions.assertEquals(queryId, UUID.fromString(queryId).toString());
        } finally {
            Deencapsulation.setField(executeEnv, "scheduler", originalScheduler);
        }
    }
}
