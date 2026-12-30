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

package com.starrocks.qe;

import com.google.common.collect.Sets;
import com.google.gson.Gson;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.common.Config;
import com.starrocks.common.Pair;
import com.starrocks.common.Status;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.metric.Metric;
import com.starrocks.metric.MetricLabel;
import com.starrocks.metric.MetricRepo;
import com.starrocks.planner.PlanFragment;
import com.starrocks.planner.ScanNode;
import com.starrocks.plugin.AuditEvent;
import com.starrocks.qe.recursivecte.RecursiveCTEExecutor;
import com.starrocks.scheduler.MVTaskRunProcessor;
import com.starrocks.scheduler.SqlTaskRunProcessor;
import com.starrocks.scheduler.Task;
import com.starrocks.scheduler.TaskBuilder;
import com.starrocks.scheduler.TaskRun;
import com.starrocks.scheduler.TaskRunBuilder;
import com.starrocks.scheduler.TaskRunContext;
import com.starrocks.sql.analyzer.Analyzer;
import com.starrocks.sql.analyzer.AnalyzerUtils;
import com.starrocks.sql.ast.DmlStmt;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.thrift.TDescriptorTable;
import com.starrocks.thrift.TMasterOpRequest;
import com.starrocks.thrift.TMasterOpResult;
import com.starrocks.thrift.TResultBatch;
import com.starrocks.thrift.TUserIdentity;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.apache.iceberg.SnapshotRef;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

public class QueryDetailTest {
    @Test
    public void testQueryDetail() {
        QueryDetail queryDetail = new QueryDetail("219a2d5443c542d4-8fc938db37c892e3", true, 1, "127.0.0.1",
                System.currentTimeMillis(), -1, -1, QueryDetail.QueryMemState.RUNNING,
                "testDb", "select * from table1 limit 1",
                "root", "", "default_catalog", "MySQL.Query", null);
        queryDetail.setProfile("bbbbb");
        queryDetail.setErrorMessage("cancelled");

        QueryDetail copyOfQueryDetail = queryDetail.copy();
        Gson gson = new Gson();
        Assertions.assertEquals(gson.toJson(queryDetail), gson.toJson(copyOfQueryDetail));

        queryDetail.setLatency(10);
        Assertions.assertEquals(-1, copyOfQueryDetail.getLatency());

        queryDetail.calculateCacheMissRatio(100, 100);
        Assertions.assertEquals((float) 50, queryDetail.getCacheMissRatio());
    }

    private static ConnectContext connectContext;
    private static StarRocksAssert starRocksAssert;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        connectContext = UtFrameUtils.initCtxForNewPrivilege(UserIdentity.ROOT);
        starRocksAssert = new StarRocksAssert(connectContext);
        Config.enable_collect_query_detail_info = true;
    }

    private ConnectContext createQueryContext() {
        ConnectContext testContext = new ConnectContext();
        testContext.setGlobalStateMgr(connectContext.getGlobalStateMgr());
        testContext.setCurrentUserIdentity(connectContext.getCurrentUserIdentity());
        testContext.setQualifiedUser(connectContext.getQualifiedUser());
        testContext.setDatabase("test_db");
        testContext.setCurrentCatalog("default_catalog");
        testContext.setQueryId(UUIDUtil.genUUID());
        testContext.setStartTime();
        testContext.getState().setIsQuery(true);
        return testContext;
    }

    private long getTimeTravelCounterValue(String timeTravelType) {
        return MetricRepo.getMetricsByName("iceberg_time_travel_query_total").stream()
                .filter(metric -> hasTimeTravelTypeLabel(metric, timeTravelType))
                .map(Metric::getValue)
                .map(Long.class::cast)
                .findFirst()
                .orElse(0L);
    }

    private boolean hasTimeTravelTypeLabel(Metric metric, String timeTravelType) {
        for (Object labelObject : metric.getLabels()) {
            MetricLabel label = (MetricLabel) labelObject;
            if ("time_travel_type".equals(label.getKey()) && timeTravelType.equals(label.getValue())) {
                return true;
            }
        }
        return false;
    }

    private IcebergTable createIcebergTableWithRef(String refName, SnapshotRef snapshotRef) {
        org.apache.iceberg.Table nativeTable = Mockito.mock(org.apache.iceberg.Table.class);
        Mockito.when(nativeTable.refs()).thenReturn(Map.of(refName, snapshotRef));
        return new IcebergTable(1L, "t0", "iceberg_catalog", null,
                "db0", "t0", "", Collections.emptyList(), nativeTable, Collections.emptyMap());
    }

    @Test
    public void testExternalQuerySource() throws Exception {
        // Test external query (user-initiated)
        String sql = "SELECT 1";
        List<StatementBase> statements = SqlParser.parse(sql, connectContext.getSessionVariable());
        StatementBase statement = statements.get(0);

        // Create a new context for this test
        ConnectContext testContext = new ConnectContext();
        testContext.setGlobalStateMgr(connectContext.getGlobalStateMgr());
        testContext.setCurrentUserIdentity(connectContext.getCurrentUserIdentity());
        testContext.setQualifiedUser(connectContext.getQualifiedUser());
        testContext.setDatabase("test_db");
        testContext.setCurrentCatalog("default_catalog");
        testContext.setQueryId(UUIDUtil.genUUID());
        testContext.setStartTime();

        // Execute using normal StmtExecutor (external query)
        StmtExecutor executor = new StmtExecutor(testContext, statement);
        testContext.setExecutor(executor);
        testContext.setThreadLocalInfo();

        // Add running query detail
        executor.addRunningQueryDetail(statement);

        // Simulate auditAfterExec to set querySource in AuditEvent
        ConnectProcessor processor = new ConnectProcessor(testContext);
        processor.auditAfterExec(sql, statement, null);

        // Verify QueryDetail query source is EXTERNAL
        QueryDetail queryDetail = testContext.getQueryDetail();
        Assertions.assertNotNull(queryDetail);
        Assertions.assertEquals(QueryDetail.QuerySource.EXTERNAL, queryDetail.getQuerySource());

        // Verify AuditEvent query source is EXTERNAL
        AuditEvent event = testContext.getAuditEventBuilder().build();
        Assertions.assertEquals("EXTERNAL", event.querySource);
    }

    @Test
    public void testInternalQuerySource() throws Exception {
        // Test internal query (system query)
        String sql = "SELECT 1";
        List<StatementBase> statements = SqlParser.parse(sql, connectContext.getSessionVariable());
        StatementBase statement = statements.get(0);

        // Create a new context for this test
        ConnectContext testContext = new ConnectContext();
        testContext.setGlobalStateMgr(connectContext.getGlobalStateMgr());
        testContext.setCurrentUserIdentity(connectContext.getCurrentUserIdentity());
        testContext.setQualifiedUser(connectContext.getQualifiedUser());
        testContext.setDatabase("test_db");
        testContext.setCurrentCatalog("default_catalog");
        testContext.setQueryId(UUIDUtil.genUUID());
        testContext.setStartTime();

        // Execute using internal StmtExecutor
        StmtExecutor executor = StmtExecutor.newInternalExecutor(testContext, statement);
        testContext.setExecutor(executor);
        testContext.setThreadLocalInfo();

        // Add running query detail
        executor.addRunningQueryDetail(statement);

        // Simulate auditAfterExec to set querySource in AuditEvent
        ConnectProcessor processor = new ConnectProcessor(testContext);
        processor.auditAfterExec(sql, statement, null);

        // Verify QueryDetail query source is INTERNAL
        QueryDetail queryDetail = testContext.getQueryDetail();
        Assertions.assertNotNull(queryDetail);
        Assertions.assertEquals(QueryDetail.QuerySource.INTERNAL, queryDetail.getQuerySource());

        // Verify AuditEvent query source is INTERNAL
        AuditEvent event = testContext.getAuditEventBuilder().build();
        Assertions.assertEquals("INTERNAL", event.querySource);
    }

    @Test
    public void testIcebergTimeTravelQueryMetric() throws Exception {
        String sql = "SELECT * FROM db0.t0 FOR VERSION AS OF 1 JOIN db0.t1 FOR VERSION AS OF 2 ON 1 = 1";
        StatementBase statement = SqlParser.parse(sql, connectContext.getSessionVariable()).get(0);
        AnalyzerUtils.collectTableRelations(statement).forEach(tableRelation -> tableRelation.setTable(new IcebergTable()));
        ConnectContext testContext = createQueryContext();

        long before = MetricRepo.COUNTER_ICEBERG_TIME_TRAVEL_QUERY_TOTAL.getValue();
        long snapshotBefore = getTimeTravelCounterValue("snapshot");
        new ConnectProcessor(testContext).auditAfterExec(sql, statement, null);
        long after = MetricRepo.COUNTER_ICEBERG_TIME_TRAVEL_QUERY_TOTAL.getValue();
        long snapshotAfter = getTimeTravelCounterValue("snapshot");

        Assertions.assertEquals(before + 1, after);
        Assertions.assertEquals(snapshotBefore + 1, snapshotAfter);
    }

    @Test
    public void testIcebergTimeTravelQueryMetricByBranch() throws Exception {
        String sql = "SELECT * FROM db0.t0 FOR VERSION AS OF 'test_branch'";
        StatementBase statement = SqlParser.parse(sql, connectContext.getSessionVariable()).get(0);
        AnalyzerUtils.collectTableRelations(statement).forEach(tableRelation ->
                tableRelation.setTable(createIcebergTableWithRef("test_branch", SnapshotRef.branchBuilder(1L).build())));

        ConnectContext testContext = createQueryContext();
        long before = MetricRepo.COUNTER_ICEBERG_TIME_TRAVEL_QUERY_TOTAL.getValue();
        long branchBefore = getTimeTravelCounterValue("branch");

        new ConnectProcessor(testContext).auditAfterExec(sql, statement, null);

        Assertions.assertEquals(before + 1, MetricRepo.COUNTER_ICEBERG_TIME_TRAVEL_QUERY_TOTAL.getValue());
        Assertions.assertEquals(branchBefore + 1, getTimeTravelCounterValue("branch"));
    }

    @Test
    public void testIcebergTimeTravelQueryMetricByTag() throws Exception {
        String sql = "SELECT * FROM db0.t0 FOR VERSION AS OF 'test_tag'";
        StatementBase statement = SqlParser.parse(sql, connectContext.getSessionVariable()).get(0);
        AnalyzerUtils.collectTableRelations(statement).forEach(tableRelation ->
                tableRelation.setTable(createIcebergTableWithRef("test_tag", SnapshotRef.tagBuilder(1L).build())));

        ConnectContext testContext = createQueryContext();
        long before = MetricRepo.COUNTER_ICEBERG_TIME_TRAVEL_QUERY_TOTAL.getValue();
        long tagBefore = getTimeTravelCounterValue("tag");

        new ConnectProcessor(testContext).auditAfterExec(sql, statement, null);

        Assertions.assertEquals(before + 1, MetricRepo.COUNTER_ICEBERG_TIME_TRAVEL_QUERY_TOTAL.getValue());
        Assertions.assertEquals(tagBefore + 1, getTimeTravelCounterValue("tag"));
    }

    @Test
    public void testIcebergTimeTravelQueryMetricByTimestamp() throws Exception {
        String sql = "SELECT * FROM db0.t0 FOR TIMESTAMP AS OF '2024-01-01 00:00:00'";
        StatementBase statement = SqlParser.parse(sql, connectContext.getSessionVariable()).get(0);
        AnalyzerUtils.collectTableRelations(statement).forEach(tableRelation -> tableRelation.setTable(new IcebergTable()));

        ConnectContext testContext = createQueryContext();
        long before = MetricRepo.COUNTER_ICEBERG_TIME_TRAVEL_QUERY_TOTAL.getValue();
        long timestampBefore = getTimeTravelCounterValue("timestamp");

        new ConnectProcessor(testContext).auditAfterExec(sql, statement, null);

        Assertions.assertEquals(before + 1, MetricRepo.COUNTER_ICEBERG_TIME_TRAVEL_QUERY_TOTAL.getValue());
        Assertions.assertEquals(timestampBefore + 1, getTimeTravelCounterValue("timestamp"));
    }

    @Test
    public void testIcebergTimeTravelQueryMetricWithMultipleTypes() throws Exception {
        String sql = "SELECT * FROM db0.t0 FOR VERSION AS OF 'test_branch' " +
                "JOIN db0.t1 FOR TIMESTAMP AS OF '2024-01-01 00:00:00' ON 1 = 1";
        StatementBase statement = SqlParser.parse(sql, connectContext.getSessionVariable()).get(0);
        List<com.starrocks.sql.ast.TableRelation> tableRelations = AnalyzerUtils.collectTableRelations(statement);
        tableRelations.get(0).setTable(createIcebergTableWithRef("test_branch", SnapshotRef.branchBuilder(1L).build()));
        tableRelations.get(1).setTable(new IcebergTable());

        ConnectContext testContext = createQueryContext();
        long before = MetricRepo.COUNTER_ICEBERG_TIME_TRAVEL_QUERY_TOTAL.getValue();
        long branchBefore = getTimeTravelCounterValue("branch");
        long timestampBefore = getTimeTravelCounterValue("timestamp");

        new ConnectProcessor(testContext).auditAfterExec(sql, statement, null);

        Assertions.assertEquals(before + 1, MetricRepo.COUNTER_ICEBERG_TIME_TRAVEL_QUERY_TOTAL.getValue());
        Assertions.assertEquals(branchBefore + 1, getTimeTravelCounterValue("branch"));
        Assertions.assertEquals(timestampBefore + 1, getTimeTravelCounterValue("timestamp"));
    }

    @Test
    public void testRegularIcebergQueryDoesNotIncreaseTimeTravelMetric() throws Exception {
        String sql = "SELECT * FROM db0.t0";
        StatementBase statement = SqlParser.parse(sql, connectContext.getSessionVariable()).get(0);
        AnalyzerUtils.collectTableRelations(statement).forEach(tableRelation -> tableRelation.setTable(new IcebergTable()));
        ConnectContext testContext = createQueryContext();

        long before = MetricRepo.COUNTER_ICEBERG_TIME_TRAVEL_QUERY_TOTAL.getValue();
        new ConnectProcessor(testContext).auditAfterExec(sql, statement, null);
        long after = MetricRepo.COUNTER_ICEBERG_TIME_TRAVEL_QUERY_TOTAL.getValue();

        Assertions.assertEquals(before, after);
    }

    @Test
    public void testImpersonatedUserInQueryDetail() throws Exception {
        String sql = "SELECT 1";
        List<StatementBase> statements = SqlParser.parse(sql, connectContext.getSessionVariable());
        StatementBase statement = statements.get(0);

        ConnectContext testContext = new ConnectContext();
        testContext.setGlobalStateMgr(connectContext.getGlobalStateMgr());
        testContext.setQualifiedUser("user_a");
        testContext.setCurrentUserIdentity(new UserIdentity("user_b", "%"));
        testContext.setDatabase("test_db");
        testContext.setCurrentCatalog("default_catalog");
        testContext.setQueryId(UUIDUtil.genUUID());
        testContext.setStartTime();

        StmtExecutor executor = new StmtExecutor(testContext, statement);
        testContext.setExecutor(executor);
        testContext.setThreadLocalInfo();

        executor.addRunningQueryDetail(statement);

        QueryDetail queryDetail = testContext.getQueryDetail();
        Assertions.assertNotNull(queryDetail);
        Assertions.assertEquals("user_a", queryDetail.getUser());
        Assertions.assertEquals("user_b", queryDetail.getImpersonatedUser());
    }

    // Some statements of a client run internal ones in the same session. Only those are INTERNAL, not the statement of
    // the client and not what the client sends next.
    @Test
    public void testInternalStatementsInClientSession() throws Exception {
        String dbName = "test_client_query_source_db";
        starRocksAssert.withDatabase(dbName).useDatabase(dbName)
                .withTable("CREATE TABLE t (v INT) PROPERTIES('replication_num'='1')");
        List<QueryDetail.QuerySource> sources = new ArrayList<>();
        new MockUp<StmtExecutor>() {
            // The subquery of a user variable. Returns one row with the value 7, in the text protocol.
            @Mock
            public Pair<List<TResultBatch>, Status> executeStmtWithExecPlan(ConnectContext context, ExecPlan plan) {
                if (context != connectContext) {
                    // A background query for column statistics.
                    return Pair.create(List.of(), new Status());
                }
                sources.add(context.getQuerySource());
                TResultBatch batch = new TResultBatch(List.of(ByteBuffer.wrap(new byte[] {1, '7'})), false, 0);
                return Pair.create(List.of(batch), new Status());
            }

            // The INSERTs of a recursive CTE.
            @Mock
            public void handleDMLStmt(ExecPlan execPlan, DmlStmt stmt) {
                sources.add(ConnectContext.get().getQuerySource());
            }
        };
        new MockUp<DefaultCoordinator.Factory>() {
            // The query of the client, or the one that the plan advisor runs. There is no BE to run it on.
            @Mock
            public DefaultCoordinator createQueryScheduler(ConnectContext context, List<PlanFragment> fragments,
                                                           List<ScanNode> scanNodes, TDescriptorTable descTable,
                                                           ExecPlan execPlan) {
                sources.add(context.getQuerySource());
                throw new IllegalStateException("no BE");
            }
        };

        QueryDetail.QuerySource internal = QueryDetail.QuerySource.INTERNAL;
        QueryDetail.QuerySource external = QueryDetail.QuerySource.EXTERNAL;
        // What runs in the session, in order, and then what the session is left with.
        Map<String, List<QueryDetail.QuerySource>> expected = Map.of(
                "SET @s = (SELECT max(v) FROM t)", List.of(internal, external),
                "SELECT /*+ SET_USER_VARIABLE(@m = (SELECT max(v) FROM t)) */ @m, v FROM t",
                List.of(internal, external, external),
                "ALTER PLAN ADVISOR ADD SELECT * FROM t", List.of(internal, external));
        Map<String, List<QueryDetail.QuerySource>> actual = new HashMap<>();
        for (String sql : expected.keySet()) {
            sources.clear();
            connectContext.setThreadLocalInfo();
            connectContext.setQuerySource(external);
            connectContext.setQueryId(UUIDUtil.genUUID());
            connectContext.getState().reset();
            StatementBase statement = SqlParser.parse(sql, connectContext.getSessionVariable()).get(0);
            new StmtExecutor(connectContext, statement).execute();
            if (connectContext.getState().isError()) {
                Assertions.assertEquals("no BE", connectContext.getState().getErrorMessage(), sql);
            }
            sources.add(connectContext.getQuerySource());
            actual.put(sql, List.copyOf(sources));
        }
        Assertions.assertEquals(expected, actual);

        sources.clear();
        connectContext.setQuerySource(external);
        connectContext.getState().reset();
        connectContext.getSessionVariable().setEnableRecursiveCTE(true);
        RecursiveCTEExecutor cteExecutor = new RecursiveCTEExecutor(connectContext);
        cteExecutor.splitOuterStmt(SqlParser.parse(
                "WITH RECURSIVE c AS (SELECT v FROM t UNION ALL SELECT v + 1 FROM c WHERE v < 3) SELECT * FROM c",
                connectContext.getSessionVariable()).get(0));
        cteExecutor.prepareRecursiveCTE();
        cteExecutor.finalizeRecursiveCTE();
        Assertions.assertEquals(List.of(internal, internal), sources);
        Assertions.assertEquals(external, connectContext.getQuerySource());
        starRocksAssert.dropDatabase(dbName);
    }

    // The INSERTs of a recursive CTE run in the session of the query, and the query then reads the temporary tables that they
    // fill. The audit log and the query metrics still have to see the query of the client, also when it fails.
    @Test
    public void testAuditOfRecursiveCTE() throws Exception {
        String dbName = "test_recursive_cte_audit_db";
        starRocksAssert.withDatabase(dbName).useDatabase(dbName)
                .withTable("CREATE TABLE t (v INT) PROPERTIES('replication_num'='1')");
        List<Boolean> isQuery = new ArrayList<>();
        AtomicBoolean failInsert = new AtomicBoolean();
        new MockUp<StmtExecutor>() {
            @Mock
            public void handleDMLStmt(ExecPlan execPlan, DmlStmt stmt) {
                isQuery.add(ConnectContext.get().getState().isQuery());
                if (failInsert.get()) {
                    throw new IllegalStateException("no INSERT");
                }
            }
        };
        new MockUp<DefaultCoordinator.Factory>() {
            @Mock
            public DefaultCoordinator createQueryScheduler(ConnectContext context, List<PlanFragment> fragments,
                                                           List<ScanNode> scanNodes, TDescriptorTable descTable,
                                                           ExecPlan execPlan) {
                if (context == connectContext) {
                    isQuery.add(context.getState().isQuery());
                }
                throw new IllegalStateException("no BE");
            }
        };

        SessionVariable sessionVariable = connectContext.getSessionVariable();
        new StmtExecutor(connectContext, SqlParser.parse("SET enable_recursive_cte = true, enable_sql_digest = true",
                sessionVariable).get(0)).execute();
        // The hint is no longer in effect when the statement is audited.
        // cbo_use_lock_db: PlannerMetaLocker does not find temporary tables, so the default, planning off a copy of the
        // tables, copies those of the CTE without their lock.
        String sql = "WITH RECURSIVE c AS (SELECT v FROM %s UNION ALL SELECT v + 1 FROM c WHERE v < 3) " +
                "SELECT /*+ SET_VAR(enable_sql_digest = false, cbo_use_lock_db = true) */ * FROM c";
        StatementBase analyzed = SqlParser.parse(String.format(sql, "t"), sessionVariable).get(0);
        Analyzer.analyze(analyzed, connectContext);
        String digest = ConnectProcessor.computeStatementDigest(analyzed);
        for (boolean fail : List.of(false, true)) {
            // Like for any other query, the digest does not depend on whether the database is written.
            String stmt = String.format(sql, fail ? dbName + ".t" : "t");
            isQuery.clear();
            failInsert.set(fail);
            connectContext.setThreadLocalInfo();
            connectContext.setQueryId(UUIDUtil.genUUID());
            connectContext.getState().reset();
            // The leader runs a forwarded statement like this, and sends the digest back.
            ConnectProcessor processor = new ConnectProcessor(connectContext);
            TMasterOpResult result = new TMasterOpResult();
            processor.executor = processor.doProxyExecute(result, new TMasterOpRequest(),
                    SqlParser.parse(stmt, sessionVariable).get(0), null);
            String error = connectContext.getState().getErrorMessage();
            Assertions.assertTrue(error.contains(fail ? "no INSERT" : "no BE"), error);
            // The INSERTs, and the query itself unless an INSERT failed.
            Assertions.assertEquals(fail ? List.of(false) : List.of(false, false, true), isQuery);
            Assertions.assertEquals(digest, result.getSql_digest());

            // A task is audited by a processor that did not run it.
            ConnectProcessor taskProcessor = new ConnectProcessor(connectContext);
            taskProcessor.setScanStatsExecutor(processor.executor);
            for (ConnectProcessor auditor : List.of(processor, taskProcessor)) {
                connectContext.getAuditEventBuilder().reset();
                auditor.auditAfterExec(stmt, processor.executor.getParsedStmt(), null);
                AuditEvent event = connectContext.getAuditEventBuilder().build();
                Assertions.assertTrue(event.isQuery);
                Assertions.assertEquals(digest, event.digest);
            }
        }
        starRocksAssert.dropDatabase(dbName);
    }

    @Test
    public void testKeepQuerySourceRestoresOnException() {
        ConnectContext context = new ConnectContext();
        Assertions.assertThrows(IllegalStateException.class, () -> {
            try (var ignored = context.keepQuerySource()) {
                context.setQuerySource(QueryDetail.QuerySource.INTERNAL);
                throw new IllegalStateException();
            }
        });
        Assertions.assertEquals(QueryDetail.QuerySource.EXTERNAL, context.getQuerySource());
    }

    // The leader first sets the session variables of the forwarding session, with an internal statement.
    @Test
    public void testForwardedStatementQuerySource() throws Exception {
        new MockUp<StmtExecutor>() {
            @Mock
            public void execute() {
            }
        };
        for (boolean isInternalStmt : List.of(false, true)) {
            TMasterOpRequest request = new TMasterOpRequest();
            request.setCatalog("default_catalog");
            request.setDb("test_db");
            request.setUser("root");
            request.setSql("SELECT 1");
            request.setIsInternalStmt(isInternalStmt);
            request.setModified_variables_sql("SET query_timeout = 10");
            request.setCurrent_user_ident(new TUserIdentity().setUsername("root").setHost("127.0.0.1"));
            request.setQueryId(UUIDUtil.genTUniqueId());
            request.setSession_id(UUID.randomUUID().toString());
            request.setIsLastStmt(true);

            ConnectContext leaderContext = createQueryContext();
            new ConnectProcessor(leaderContext).proxyExecute(request, null);
            Assertions.assertFalse(leaderContext.getState().isError(), leaderContext.getState().getErrorMessage());
            Assertions.assertEquals(
                    isInternalStmt ? QueryDetail.QuerySource.INTERNAL : QueryDetail.QuerySource.EXTERNAL,
                    leaderContext.getQueryDetail().getQuerySource());
        }
    }

    @Test
    public void testTaskQuerySource(@Mocked StatementBase mockStmt) throws Exception {
        // Test task query using SqlTaskRunProcessor
        String sql = "SELECT 1";

        // Create a new context for this test
        ConnectContext testContext = new ConnectContext();
        testContext.setGlobalStateMgr(connectContext.getGlobalStateMgr());
        testContext.setCurrentUserIdentity(connectContext.getCurrentUserIdentity());
        testContext.setQualifiedUser(connectContext.getQualifiedUser());
        testContext.setDatabase("test_db");
        testContext.setCurrentCatalog("default_catalog");
        testContext.setQueryId(UUIDUtil.genUUID());
        testContext.setStartTime();

        Task task = new Task("test_task");
        task.setDefinition(sql);
        task.setCatalogName("default_catalog");
        task.setDbName("test_db");

        TaskRun taskRun = new TaskRun();
        taskRun.setTask(task);
        taskRun.setConnectContext(testContext);
        taskRun.setProperties(new java.util.HashMap<>());
        taskRun.initStatus(UUID.randomUUID().toString(), System.currentTimeMillis());

        TaskRunContext taskRunContext = taskRun.buildTaskRunContext();
        taskRunContext.setCtx(testContext);

        SqlTaskRunProcessor processor = new SqlTaskRunProcessor();
        processor.processTaskRun(taskRunContext);

        Assertions.assertEquals(QueryDetail.QuerySource.TASK, testContext.getQuerySource());
        AuditEvent event = testContext.getAuditEventBuilder().build();
        Assertions.assertEquals(QueryDetail.QuerySource.TASK.name(), event.querySource);
    }

    @Test
    public void testMVQuerySource() throws Exception {
        String dbName = "test_mv_query_source_db";
        String tableName = "test_mv_query_source_table";
        String mvName = "test_mv_query_source";

        starRocksAssert
                .withDatabase(dbName)
                .useDatabase(dbName)
                .withTable("CREATE TABLE " + tableName + " (id INT, name VARCHAR(100)) " +
                        "PROPERTIES('replication_num'='1')");
        String mvSql = "CREATE MATERIALIZED VIEW " + mvName +
                " REFRESH DEFERRED MANUAL AS SELECT id, name FROM " + tableName;
        starRocksAssert.ddl(mvSql);

        MaterializedView mv = starRocksAssert.getMv(dbName, mvName);

        Task task = TaskBuilder.buildMvTask(mv, dbName);
        java.util.Map<String, String> testProperties = task.getProperties();
        testProperties.put(TaskRun.IS_TEST, "true");
        TaskRun taskRun = TaskRunBuilder.newBuilder(task).build();
        taskRun.initStatus(UUID.randomUUID().toString(), System.currentTimeMillis());

        MVTaskRunProcessor processor = (MVTaskRunProcessor) taskRun.getProcessor();

        TaskRunContext taskRunContext = taskRun.buildTaskRunContext();
        processor.prepare(taskRunContext);

        processor.processTaskRun(taskRunContext);

        ConnectContext mvCtx = taskRunContext.getCtx();

        // Manually call auditAfterExec to set querySource in AuditEvent
        ConnectProcessor connectProcessor = new ConnectProcessor(mvCtx);
        connectProcessor.auditAfterExec("REFRESH MATERIALIZED VIEW " + mvName, null, null);

        Assertions.assertEquals(QueryDetail.QuerySource.MV, mvCtx.getQuerySource());
        AuditEvent event = mvCtx.getAuditEventBuilder().build();
        Assertions.assertEquals("MV", event.querySource);

        starRocksAssert.dropDatabase(dbName);

    }

    @Test
    public void testAuditAfterExecWithCatalogMetricsAndBigQueryLog(@Mocked StmtExecutor mockExecutor) throws Exception {
        String sql = "SELECT 1";
        StatementBase statement = SqlParser.parse(sql, connectContext.getSessionVariable()).get(0);

        ConnectContext testContext = new ConnectContext();
        testContext.setGlobalStateMgr(connectContext.getGlobalStateMgr());
        testContext.setCurrentUserIdentity(connectContext.getCurrentUserIdentity());
        testContext.setQualifiedUser(connectContext.getQualifiedUser());
        testContext.setDatabase("test_db");
        testContext.setCurrentCatalog("default_catalog");
        testContext.setQueryId(UUIDUtil.genUUID());
        testContext.setStartTime();
        testContext.getState().setIsQuery(true);
        testContext.getSessionVariable().setEnableBigQueryLog(true);
        testContext.getSessionVariable().setBigQueryLogCpuSecondThreshold(11L);
        testContext.getSessionVariable().setBigQueryLogScanBytesThreshold(22L);
        testContext.getSessionVariable().setBigQueryLogScanRowsThreshold(33L);

        new mockit.Expectations() {
            {
                mockExecutor.getCatalogTypesInvolved();
                result = Sets.newHashSet("hive");
                minTimes = 0;
            }
        };

        long oldSlowLogMs = Config.qe_slow_log_ms;
        try {
            Config.qe_slow_log_ms = 0;
            ConnectProcessor processor = new ConnectProcessor(testContext);
            Deencapsulation.setField(processor, "executor", mockExecutor);
            processor.auditAfterExec(sql, statement, null);
        } finally {
            Config.qe_slow_log_ms = oldSlowLogMs;
        }

        AuditEvent event = testContext.getAuditEventBuilder().build();
        Assertions.assertTrue(event.isQuery);
        Assertions.assertEquals(11L, event.bigQueryLogCPUSecondThreshold);
        Assertions.assertEquals(22L, event.bigQueryLogScanBytesThreshold);
        Assertions.assertEquals(33L, event.bigQueryLogScanRowsThreshold);
    }

    @Test
    public void testAuditAfterExecWithCatalogMetricsErrorType(@Mocked StmtExecutor mockExecutor) throws Exception {
        String sql = "SELECT 1";
        StatementBase statement = SqlParser.parse(sql, connectContext.getSessionVariable()).get(0);

        ConnectContext testContext = new ConnectContext();
        testContext.setGlobalStateMgr(connectContext.getGlobalStateMgr());
        testContext.setCurrentUserIdentity(connectContext.getCurrentUserIdentity());
        testContext.setQualifiedUser(connectContext.getQualifiedUser());
        testContext.setDatabase("test_db");
        testContext.setCurrentCatalog("default_catalog");
        testContext.setQueryId(UUIDUtil.genUUID());
        testContext.setStartTime();
        testContext.getState().setIsQuery(true);
        testContext.getState().setStateType(QueryState.MysqlStateType.ERR);

        new mockit.Expectations() {
            {
                mockExecutor.getCatalogTypesInvolved();
                result = Sets.newHashSet("hive");
                minTimes = 0;
            }
        };

        ConnectProcessor processor = new ConnectProcessor(testContext);
        Deencapsulation.setField(processor, "executor", mockExecutor);

        long timeoutBefore = MetricRepo.COUNTER_CATALOG_QUERY_TIMEOUT.getMetric("hive").getValue();
        long internalBefore = MetricRepo.COUNTER_CATALOG_QUERY_INTERNAL_ERR.getMetric("hive").getValue();

        testContext.getState().setErrType(QueryState.ErrType.EXEC_TIME_OUT);
        processor.auditAfterExec(sql, statement, null);
        Assertions.assertEquals(timeoutBefore + 1,
                MetricRepo.COUNTER_CATALOG_QUERY_TIMEOUT.getMetric("hive").getValue());

        testContext.getState().setErrType(QueryState.ErrType.INTERNAL_ERR);
        processor.auditAfterExec(sql, statement, null);
        Assertions.assertEquals(internalBefore + 1,
                MetricRepo.COUNTER_CATALOG_QUERY_INTERNAL_ERR.getMetric("hive").getValue());
    }
}
