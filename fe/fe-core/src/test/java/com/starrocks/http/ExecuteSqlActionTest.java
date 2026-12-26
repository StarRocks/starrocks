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

import com.starrocks.common.InternalErrorCode;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.Status;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.metric.MetricRepo;
import com.starrocks.planner.PlanFragment;
import com.starrocks.planner.ScanNode;
import com.starrocks.plugin.AuditEvent;
import com.starrocks.proto.PQueryStatistics;
import com.starrocks.qe.AuditEventProcessor;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.ConnectScheduler;
import com.starrocks.qe.DefaultCoordinator;
import com.starrocks.qe.RowBatch;
import com.starrocks.qe.SessionVariable;
import com.starrocks.rpc.RpcException;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.service.ExecuteEnv;
import com.starrocks.sql.analyzer.ShowStmtToSelectStmtConverter;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.ShowStmt;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.thrift.TDescriptorTable;
import com.starrocks.thrift.TResultBatch;
import com.starrocks.thrift.TStatusCode;
import mockit.Delegate;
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
import okio.Buffer;
import okio.BufferedSource;
import org.awaitility.Awaitility;
import org.json.JSONObject;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer.MethodName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@TestMethodOrder(MethodName.class)
public class ExecuteSqlActionTest extends StarRocksHttpTestCase {
    private static final String QUERY_EXECUTE_API = "/api/v1/catalogs/default_catalog/sql";
    private static final UUID QUERY_ID = UUID.fromString("12345678-1234-5678-9abc-def012345678");
    private static final String ROW = "{\"data\":[1]}\n";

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

    @Test
    public void testFailedBatchClosesConnection(@Mocked DefaultCoordinator coordinator) throws Exception {
        mockQueryCoordinator(coordinator);
        Queue<Object> results = new ArrayDeque<>();
        returnResults(coordinator, results);
        List<AuditEvent> audits = recordQueryAudits();

        // SHOW ... WHERE runs as a query. The one on information_schema cannot be planned here.
        new MockUp<ShowStmtToSelectStmtConverter>() {
            @Mock
            public static QueryStatement toSelectStmt(ShowStmt stmt) {
                return (QueryStatement) SqlParser.parse("select 1", new SessionVariable()).get(0);
            }
        };

        // BE can report a failure along with the statistics of the query, before or after it returned rows.
        for (String sql : List.of("select 1", "show variables where variable_name = 'autocommit'")) {
            for (int rows : new int[] {0, 1}) {
                for (boolean onlyOutputResultRaw : new boolean[] {false, true}) {
                    String name = sql + ", " + rows + " rows, onlyOutputResultRaw=" + onlyOutputResultRaw;
                    audits.clear();
                    if (rows > 0) {
                        results.add(rowBatch(ROW));
                    }
                    results.add(failedBatch(InternalErrorCode.INTERNAL_ERR, 3));

                    String received = readBrokenResponse(sqlRequest(sql, onlyOutputResultRaw));
                    Assertions.assertEquals(rows > 0, received.contains(ROW), name + ": " + received);
                    Assertions.assertFalse(received.contains("\"statistics\""), name + ": " + received);
                    Assertions.assertEquals(1, audits.size(), name);
                    Assertions.assertEquals("ERR", audits.get(0).state, name);
                    Assertions.assertEquals(3, audits.get(0).scanRows, name);
                }
            }
        }
    }

    @Test
    public void testRetryBeforeAnyRowContinuesTheResponse(@Mocked DefaultCoordinator coordinator) throws Exception {
        mockQueryCoordinator(coordinator);
        Queue<Object> results = new ArrayDeque<>(List.of(
                new RpcException("host", "test failure of the first attempt"), rowBatch(ROW), lastBatch()));
        returnResults(coordinator, results);

        try (Response response = networkClient.newCall(sqlRequest("select 1")).execute()) {
            String body = Objects.requireNonNull(response.body()).string();
            Assertions.assertEquals(List.of("connectionId", "meta", "data", "statistics"), body.lines()
                    .map(line -> new JSONObject(line).keys().next()).toList(), body);
        }
        Assertions.assertTrue(results.isEmpty(), "The query must be retried");
    }

    @Test
    public void testNoRetryOnceRowsAreSent(@Mocked DefaultCoordinator coordinator) throws Exception {
        mockQueryCoordinator(coordinator);
        Queue<Object> results = new ArrayDeque<>();
        returnResults(coordinator, results);

        // Both are retried as long as the client has no rows.
        for (Object failure : List.of(new RpcException("host", "test failure after a row"),
                failedBatch(InternalErrorCode.CANCEL_NODE_NOT_ALIVE_ERR, 3))) {
            results.clear();
            results.addAll(List.of(rowBatch(ROW), failure, rowBatch(ROW), lastBatch()));
            String received = readBrokenResponse(sqlRequest("select 1"));
            Assertions.assertEquals(1, received.lines().filter(ROW.strip()::equals).count(), failure + ": " + received);
            Assertions.assertEquals(2, results.size(), failure + ": the query must not run again");
        }
    }

    // Returns what the client got of a response that started and then ended with the connection, not with a last chunk.
    private String readBrokenResponse(Request request) throws IOException {
        OkHttpClient client = networkClient.newBuilder()
                .retryOnConnectionFailure(false)
                .callTimeout(10, TimeUnit.SECONDS)
                .build();
        Buffer received = new Buffer();
        try (Response response = client.newCall(request).execute()) {
            Assertions.assertEquals(200, response.code(), "The streaming response has already started");
            BufferedSource body = Objects.requireNonNull(response.body()).source();
            IOException error = Assertions.assertThrows(IOException.class, () -> {
                while (body.read(received, 8192) != -1) {
                    // Keep what arrives before the failure.
                }
            }, () -> "The response looks complete: " + received.clone().readUtf8());
            Assertions.assertFalse(error instanceof InterruptedIOException, "The connection must close without timing out");
        } finally {
            client.connectionPool().evictAll();
        }
        return received.readUtf8();
    }

    // getNext() returns the batches and throws the exceptions of the queue, in order.
    private static void returnResults(DefaultCoordinator coordinator, Queue<Object> results) throws Exception {
        new Expectations() {
            {
                coordinator.getNext();
                result = new Delegate<RowBatch>() {
                    RowBatch getNext() throws Exception {
                        Object next = results.remove();
                        if (next instanceof Exception failure) {
                            throw failure;
                        }
                        return (RowBatch) next;
                    }
                };
            }
        };
    }

    private static RowBatch rowBatch(String row) {
        RowBatch batch = new RowBatch();
        batch.setEos(false);
        batch.setBatch(new TResultBatch(List.of(ByteBuffer.wrap(row.getBytes(StandardCharsets.UTF_8))), false, 0));
        return batch;
    }

    private static RowBatch lastBatch() {
        RowBatch batch = new RowBatch();
        batch.setQueryStatistics(new PQueryStatistics());
        return batch;
    }

    private static RowBatch failedBatch(InternalErrorCode errorCode, long scanRows) {
        RowBatch batch = new RowBatch();
        batch.setStatus(new Status(TStatusCode.INTERNAL_ERROR, "test failure on BE"));
        batch.setInternalErrorCode(errorCode);
        PQueryStatistics statistics = new PQueryStatistics();
        statistics.scanRows = scanRows;
        batch.setQueryStatistics(statistics);
        return batch;
    }

    private static List<AuditEvent> recordQueryAudits() {
        List<AuditEvent> audits = new CopyOnWriteArrayList<>();
        new MockUp<AuditEventProcessor>() {
            @Mock
            public void handleAuditEvent(AuditEvent event) {
                if (event.type == AuditEvent.EventType.AFTER_QUERY) {
                    audits.add(event);
                }
            }
        };
        return audits;
    }

    private Request sqlRequest(String sql) {
        return sqlRequest(sql, false);
    }

    private Request sqlRequest(String sql, boolean onlyOutputResultRaw) {
        return new Request.Builder()
                .addHeader("Authorization", rootAuth)
                .url(BASE_URL + QUERY_EXECUTE_API)
                .post(RequestBody.create(JSON, new JSONObject().put("query", sql)
                        .put("onlyOutputResultRaw", onlyOutputResultRaw).toString()))
                .build();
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
