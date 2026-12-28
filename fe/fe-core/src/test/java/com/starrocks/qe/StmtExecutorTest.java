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

import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.starrocks.alter.reshard.presplit.LoadKind;
import com.starrocks.alter.reshard.presplit.PreSplitProfile;
import com.starrocks.authorization.AccessDeniedException;
import com.starrocks.authorization.PrivilegeType;
import com.starrocks.catalog.BlackHoleTable;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableFunctionTable;
import com.starrocks.catalog.TableWriteTrait;
import com.starrocks.common.Config;
import com.starrocks.common.FeConstants;
import com.starrocks.common.InternalErrorCode;
import com.starrocks.common.Pair;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.Status;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.common.util.ProfileKeyDictionary;
import com.starrocks.common.util.ProfileManager;
import com.starrocks.common.util.ProfilingExecPlan;
import com.starrocks.common.util.RuntimeProfile;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.fs.HdfsUtil;
import com.starrocks.lake.LakeMetaVersionNotFoundException;
import com.starrocks.listener.GlobalLoadJobListenerBus;
import com.starrocks.load.DeleteMgr;
import com.starrocks.load.EtlJobType;
import com.starrocks.load.loadv2.InsertLoadJob;
import com.starrocks.load.loadv2.InsertLoadTxnCallback;
import com.starrocks.load.loadv2.LoadMgr;
import com.starrocks.metric.MetricRepo;
import com.starrocks.metric.WarehouseMetricMgr;
import com.starrocks.mysql.MysqlChannel;
import com.starrocks.mysql.MysqlSerializer;
import com.starrocks.planner.DataPartition;
import com.starrocks.planner.DescriptorTable;
import com.starrocks.planner.PlanFragment;
import com.starrocks.planner.PlanFragmentId;
import com.starrocks.planner.PlanNode;
import com.starrocks.planner.PlanNodeId;
import com.starrocks.planner.RangeColocateUnalignedException;
import com.starrocks.planner.ScanNode;
import com.starrocks.planner.TupleDescriptor;
import com.starrocks.proto.PQueryStatistics;
import com.starrocks.qe.QueryDetail.QueryMemState;
import com.starrocks.qe.QueryState.MysqlStateType;
import com.starrocks.qe.scheduler.Coordinator;
import com.starrocks.rpc.RpcException;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.MetadataMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.ExplainAnalyzer;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.analyzer.Analyzer;
import com.starrocks.sql.analyzer.AnalyzerUtils;
import com.starrocks.sql.analyzer.Authorizer;
import com.starrocks.sql.ast.DeleteStmt;
import com.starrocks.sql.ast.DmlStmt;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.OriginStatement;
import com.starrocks.sql.ast.QualifiedName;
import com.starrocks.sql.ast.ShowFrontendsStmt;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.txn.BeginStmt;
import com.starrocks.sql.ast.txn.CommitStmt;
import com.starrocks.sql.ast.txn.RollbackStmt;
import com.starrocks.sql.common.ErrorType;
import com.starrocks.sql.common.LargeInPredicateException;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.parser.AstBuilder;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.task.LoadEtlTask;
import com.starrocks.thrift.TDescriptorTable;
import com.starrocks.thrift.TPlanNode;
import com.starrocks.thrift.TResultBatch;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.PlainInsertOnEmptyPartitionsConflictException;
import com.starrocks.transaction.TabletCommitInfo;
import com.starrocks.transaction.TabletFailInfo;
import com.starrocks.transaction.TransactionCommitFailedException;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.TxnCommitAttachment;
import com.starrocks.transaction.VisibleStateWaiter;
import com.starrocks.type.IntegerType;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import com.starrocks.warehouse.cngroup.ComputeResource;
import com.starrocks.warehouse.cngroup.WarehouseComputeResource;
import mockit.Expectations;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

public class StmtExecutorTest {
    private static class DummyPlanNode extends PlanNode {
        DummyPlanNode(PlanNodeId id, long cardinality) {
            super(id, "DummyPlanNode");
            this.cardinality = cardinality;
        }

        @Override
        protected void toThrift(TPlanNode msg) {
            // no-op for unit tests
        }
    }

    // Counts StatementPlanner.plan() calls from a faked static method, which cannot capture a local.
    private static final AtomicInteger PLAN_COUNT = new AtomicInteger();

    private static ExecPlan buildMinimalExecPlan(long cardinality) {
        ExecPlan execPlan = new ExecPlan();
        PlanNode root = new DummyPlanNode(new PlanNodeId(0), cardinality);
        PlanFragment fragment = new PlanFragment(new PlanFragmentId(0), root, DataPartition.UNPARTITIONED);
        execPlan.getFragments().add(fragment);
        Deencapsulation.setField(execPlan, "descTbl", new DescriptorTable());
        return execPlan;
    }

    // StatementPlanner.plan and ProfilingExecPlan.buildFrom are static, so a fake of either cannot
    // capture a local; the plans they see have to land on static fields.
    private static final List<ExecPlan> PLANNED_PLANS = Lists.newArrayList();
    private static final List<ExecPlan> PROFILED_PLANS = Lists.newArrayList();
    @Test
    public void testIsForwardToLeader(@Mocked ConnectContext ctx) {
        MysqlSerializer serializer = MysqlSerializer.newInstance();
        GlobalStateMgr state = Deencapsulation.newInstance(GlobalStateMgr.class);
        Thread testThread = Thread.currentThread();
        AtomicInteger leaderCallCount = new AtomicInteger(0);

        new MockUp<GlobalStateMgr>() {
            @Mock
            public GlobalStateMgr getCurrentState() {
                return state;
            }

            @Mock
            public boolean isReady() {
                return true;
            }

            @Mock
            public boolean isLeader() {
                if (Thread.currentThread() != testThread) {
                    return false;
                }
                return leaderCallCount.getAndIncrement() > 0;
            }

            @Mock
            public boolean isInTransferringToLeader() {
                return Thread.currentThread() == testThread;
            }
        };

        new Expectations(ctx) {
            {
                ctx.getSerializer();
                minTimes = 0;
                result = serializer;
                ctx.getExecTimeout();
                minTimes = 0;
                result = 10;
            }
        };

        Assertions.assertFalse(new StmtExecutor(ctx, new ShowFrontendsStmt()).isForwardToLeader());
    }

    @Test
    public void testWaitCurrentFeTransferToLeaderTimeout(@Mocked ConnectContext ctx) {
        MysqlSerializer serializer = MysqlSerializer.newInstance();
        GlobalStateMgr state = Deencapsulation.newInstance(GlobalStateMgr.class);

        new MockUp<GlobalStateMgr>() {
            @Mock
            public GlobalStateMgr getCurrentState() {
                return state;
            }

            @Mock
            public boolean isLeader() {
                return false;
            }

            @Mock
            public boolean isInTransferringToLeader() {
                return true;
            }
        };

        // The wait is bounded by the statement's own exec timeout; a zero budget clamps to 1 ms.
        new Expectations(ctx) {
            {
                ctx.getSerializer();
                minTimes = 0;
                result = serializer;
                ctx.getExecTimeout();
                minTimes = 0;
                result = 0;
            }
        };

        StarRocksPlannerException exception = Assertions.assertThrows(StarRocksPlannerException.class,
                () -> new StmtExecutor(ctx, new ShowFrontendsStmt()).isForwardToLeader());
        Assertions.assertTrue(exception.getMessage().contains(
                "timed out after 1 ms waiting current FE node transferring to LEADER state"));
    }

    @Test
    public void testForwardExplicitTxnSelectOnFollower(@Mocked ConnectContext ctx) {
        StatementBase stmt;
        MysqlSerializer serializer = MysqlSerializer.newInstance();
        GlobalStateMgr state = Deencapsulation.newInstance(GlobalStateMgr.class);
        SqlParser sqlParser = new SqlParser(AstBuilder.getInstance());

        new MockUp<GlobalStateMgr>() {
            @Mock
            public GlobalStateMgr getCurrentState() {
                return state;
            }

            @Mock
            public GlobalStateMgr getServingState() {
                return state;
            }

            @Mock
            public boolean isReady() {
                return true;
            }

            @Mock
            public SqlParser getSqlParser() {
                return sqlParser;
            }

            @Mock
            public boolean isLeader() {
                return false;
            }

            @Mock
            public boolean isInTransferringToLeader() {
                return false;
            }
        };

        new Expectations() {
            {
                ctx.getSerializer();
                minTimes = 0;
                result = serializer;

                ctx.getTxnId();
                minTimes = 0;
                result = 1L;

                ctx.isQueryStmt((StatementBase) any);
                minTimes = 0;
                result = true;
            }
        };

        // Parse after expectations to ensure GlobalStateMgr.getSqlParser() is properly mocked
        stmt = SqlParser.parseSingleStatement("select 1", SqlModeHelper.MODE_DEFAULT);
        StmtExecutor executor = new StmtExecutor(ctx, stmt);
        Assertions.assertTrue(executor.isForwardToLeader());
    }

    @Test
    public void testExecType() {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ConnectContext.threadLocalInfo.set(ctx);

        StatementBase stmt = SqlParser.parseSingleStatement("select * from t1", SqlModeHelper.MODE_DEFAULT);
        StmtExecutor executor = new StmtExecutor(new ConnectContext(), stmt);
        Assertions.assertEquals("Query", executor.getExecType());
        Assertions.assertFalse(executor.isExecLoadType());
        Assertions.assertEquals(ConnectContext.get().getSessionVariable().getQueryTimeoutS(), executor.getExecTimeout());

        stmt = SqlParser.parseSingleStatement("insert into t1 select * from t2", SqlModeHelper.MODE_DEFAULT);
        executor = new StmtExecutor(new ConnectContext(), stmt);
        Assertions.assertEquals("Insert", executor.getExecType());
        Assertions.assertTrue(executor.isExecLoadType());
        Assertions.assertEquals(ConnectContext.get().getSessionVariable().getInsertTimeoutS(), executor.getExecTimeout());

        stmt = SqlParser.parseSingleStatement("create table t1 as select * from t2", SqlModeHelper.MODE_DEFAULT);
        executor = new StmtExecutor(new ConnectContext(), stmt);
        Assertions.assertEquals("Insert", executor.getExecType());
        Assertions.assertTrue(executor.isExecLoadType());
        Assertions.assertEquals(ConnectContext.get().getSessionVariable().getInsertTimeoutS(), executor.getExecTimeout());

        stmt = SqlParser.parseSingleStatement("update t1 set k1 = 1 where k2 = 1", SqlModeHelper.MODE_DEFAULT);
        executor = new StmtExecutor(new ConnectContext(), stmt);
        Assertions.assertEquals("Update", executor.getExecType());
        Assertions.assertTrue(executor.isExecLoadType());
        Assertions.assertEquals(ConnectContext.get().getSessionVariable().getInsertTimeoutS(), executor.getExecTimeout());

        stmt = SqlParser.parseSingleStatement("delete from t1 where k2 = 1", SqlModeHelper.MODE_DEFAULT);
        executor = new StmtExecutor(new ConnectContext(), stmt);
        Assertions.assertEquals("Delete", executor.getExecType());
        Assertions.assertTrue(executor.isExecLoadType());
        Assertions.assertEquals(ConnectContext.get().getSessionVariable().getInsertTimeoutS(), executor.getExecTimeout());
    }

    @Test
    public void testProcessQueryStatisticsUpdatesReturnRowsForOutfileOnly() {
        // OUTFILE (and Arrow Flight) queries do not deliver result rows through the normal row
        // batches, so context.returnRows is never accumulated from batch row sizes and must be taken
        // from the BE-reported statistics.returnedRows. Regular queries already count rows per batch,
        // so they must NOT pull from statistics here, otherwise the count would be doubled.

        // 1) OUTFILE query: returnRows should come from statistics.returnedRows (empty result batch).
        ConnectContext outfileCtx = UtFrameUtils.createDefaultCtx();
        StatementBase outfileStmt = SqlParser.parseSingleStatement("select 1", SqlModeHelper.MODE_DEFAULT);
        outfileStmt.setOrigStmt(new OriginStatement("select 1", 0));
        StmtExecutor outfileExecutor = new StmtExecutor(outfileCtx, outfileStmt);

        RowBatch outfileBatch = new RowBatch();
        PQueryStatistics outfileStats = new PQueryStatistics();
        outfileStats.returnedRows = 42L;
        outfileBatch.setQueryStatistics(outfileStats);

        outfileCtx.resetReturnRows();
        outfileExecutor.processQueryStatisticsFromResult(outfileBatch, null, true);
        Assertions.assertEquals(42L, outfileCtx.getReturnRows());

        // 2) Regular (non-OUTFILE, non-Arrow-Flight) query: returnRows must NOT be pulled from
        //    statistics; it stays at whatever the per-batch loop accumulated (0 here).
        ConnectContext plainCtx = UtFrameUtils.createDefaultCtx();
        StatementBase plainStmt = SqlParser.parseSingleStatement("select 1", SqlModeHelper.MODE_DEFAULT);
        plainStmt.setOrigStmt(new OriginStatement("select 1", 0));
        StmtExecutor plainExecutor = new StmtExecutor(plainCtx, plainStmt);

        RowBatch plainBatch = new RowBatch();
        PQueryStatistics plainStats = new PQueryStatistics();
        plainStats.returnedRows = 99L;
        plainBatch.setQueryStatistics(plainStats);

        plainCtx.resetReturnRows();
        plainExecutor.processQueryStatisticsFromResult(plainBatch, null, false);
        Assertions.assertEquals(0L, plainCtx.getReturnRows());
    }

    @Test
    public void buildTopLevelProfile_createsProfileWithCorrectSummaryInfo() {
        new MockUp<WarehouseManager>() {
            @Mock
            public String getWarehouseComputeResourceName(ComputeResource computeResource) {
                return "default_warehouse";
            }
        };

        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ConnectContext.threadLocalInfo.set(ctx);
        StatementBase stmt = SqlParser.parseSingleStatement("select * from t1", SqlModeHelper.MODE_DEFAULT);
        ConnectContext executorContext = new ConnectContext();
        try (PreSplitProfile.Scope ignored =
                     PreSplitProfile.startAttempt(executorContext, LoadKind.INSERT_FROM_TABLE)) {
            // A completed attempt is enough to make the diagnostic node visible.
        }
        StmtExecutor executor = new StmtExecutor(executorContext, stmt);
        RuntimeProfile profile = Deencapsulation.invoke(executor, "buildTopLevelProfile");

        Assertions.assertNotNull(profile);
        Assertions.assertEquals("Query", profile.getName());
        RuntimeProfile summaryProfile = profile.getChild("Summary");
        Assertions.assertNotNull(summaryProfile);
        Assertions.assertEquals("Running", summaryProfile.getInfoString(ProfileManager.QUERY_STATE));
        Assertions.assertEquals("default_warehouse", summaryProfile.getInfoString(ProfileManager.WAREHOUSE_CNGROUP));
        Assertions.assertNotNull(profile.getChild(PreSplitProfile.PROFILE_NAME));
    }

    @Test
    public void testGetRedactedOriginStmtInStringScenarios() {
        // Case 1: Plain SQL should be returned as-is.
        StatementBase plainStmt = SqlParser.parseSingleStatement(
                "SELECT * FROM t0 WHERE id = 1",
                SqlModeHelper.MODE_DEFAULT);
        StmtExecutor plainExecutor = new StmtExecutor(UtFrameUtils.createDefaultCtx(), plainStmt);
        String plainResult = plainExecutor.getRedactedOriginStmtInString();
        Assertions.assertEquals("SELECT * FROM t0 WHERE id = 1", plainResult);
        // not a copy: a statement without credentials is held in memory once
        Assertions.assertSame(plainExecutor.getOriginStmtInString(), plainResult);

        // Case 2: INSERT ... SELECT FROM FILES should redact both key and secret.
        StatementBase insertSelectFilesStmt = SqlParser.parseSingleStatement(
                "INSERT INTO t0 SELECT * FROM FILES(" +
                        "\"path\"=\"s3://bucket/data.parquet\", " +
                        "\"format\"=\"parquet\", " +
                        "\"aws.s3.access_key\"=\"AKIA_STMT_EXECUTOR\", " +
                        "\"aws.s3.secret_key\"=\"STMT_EXECUTOR_SECRET\")",
                SqlModeHelper.MODE_DEFAULT);
        StmtExecutor insertSelectFilesExecutor =
                new StmtExecutor(UtFrameUtils.createDefaultCtx(), insertSelectFilesStmt);
        String insertSelectFilesRedacted = insertSelectFilesExecutor.getRedactedOriginStmtInString();
        Assertions.assertFalse(insertSelectFilesRedacted.contains("AKIA_STMT_EXECUTOR"));
        Assertions.assertFalse(insertSelectFilesRedacted.contains("STMT_EXECUTOR_SECRET"));
        Assertions.assertTrue(insertSelectFilesRedacted.contains("***"));
        // redacted once per statement, and the statement that is executed or forwarded keeps its credentials
        Assertions.assertSame(insertSelectFilesRedacted, insertSelectFilesExecutor.getRedactedOriginStmtInString());
        Assertions.assertTrue(insertSelectFilesExecutor.getOriginStmtInString().contains("STMT_EXECUTOR_SECRET"));

        // Case 3: SELECT FROM FILES should redact secret.
        StatementBase selectFilesStmt = SqlParser.parseSingleStatement(
                "SELECT * FROM FILES(\"path\"=\"s3://bucket/data.parquet\", " +
                        "\"aws.s3.secret_key\"=\"RETRY_SECRET\")",
                SqlModeHelper.MODE_DEFAULT);
        StmtExecutor selectFilesExecutor = new StmtExecutor(UtFrameUtils.createDefaultCtx(), selectFilesStmt);
        String selectFilesRedacted = selectFilesExecutor.getRedactedOriginStmtInString();
        Assertions.assertFalse(selectFilesRedacted.contains("RETRY_SECRET"));
        Assertions.assertTrue(selectFilesRedacted.contains("***"));
    }

    @Test
    public void testBuildTopLevelProfileSqlStatementScenarios() {
        new MockUp<WarehouseManager>() {
            @Mock
            public String getWarehouseComputeResourceName(ComputeResource computeResource) {
                return "default_warehouse";
            }
        };

        // Case 1: Plain SELECT should not be changed.
        ConnectContext plainCtx = UtFrameUtils.createDefaultCtx();
        ConnectContext.threadLocalInfo.set(plainCtx);
        StatementBase plainStmt = SqlParser.parseSingleStatement("SELECT 1", SqlModeHelper.MODE_DEFAULT);
        StmtExecutor plainExecutor = new StmtExecutor(plainCtx, plainStmt);
        RuntimeProfile plainProfile = Deencapsulation.invoke(plainExecutor, "buildTopLevelProfile");
        RuntimeProfile plainSummaryProfile = plainProfile.getChild("Summary");
        String plainSqlInProfile = plainSummaryProfile.getInfoString(ProfileManager.SQL_STATEMENT);
        Assertions.assertNotNull(plainSqlInProfile);
        Assertions.assertFalse(plainSqlInProfile.contains("***"),
                "Plain SELECT should skip credential redaction in profile SQL");

        // Case 2: Audit-encrypt path should redact password.
        ConnectContext encryptCtx = UtFrameUtils.createDefaultCtx();
        ConnectContext.threadLocalInfo.set(encryptCtx);
        StatementBase encryptStmt = SqlParser.parseSingleStatement(
                "CREATE USER 'u1' IDENTIFIED BY 'secret'",
                SqlModeHelper.MODE_DEFAULT);
        StmtExecutor encryptExecutor = new StmtExecutor(encryptCtx, encryptStmt);
        RuntimeProfile encryptProfile = Deencapsulation.invoke(encryptExecutor, "buildTopLevelProfile");
        RuntimeProfile encryptSummaryProfile = encryptProfile.getChild("Summary");
        String encryptSqlInProfile = encryptSummaryProfile.getInfoString(ProfileManager.SQL_STATEMENT);
        Assertions.assertNotNull(encryptSqlInProfile);
        Assertions.assertFalse(encryptSqlInProfile.contains("secret"));
        Assertions.assertTrue(encryptSqlInProfile.contains("***"));

        // Case 3: Desensitize path should digest literals.
        boolean oldDesensitize = Config.enable_sql_desensitize_in_log;
        Config.enable_sql_desensitize_in_log = true;
        try {
            ConnectContext desensitizeCtx = UtFrameUtils.createDefaultCtx();
            ConnectContext.threadLocalInfo.set(desensitizeCtx);
            StatementBase desensitizeStmt = SqlParser.parseSingleStatement(
                    "SELECT * FROM t0 WHERE k1 = 12345",
                    SqlModeHelper.MODE_DEFAULT);
            StmtExecutor desensitizeExecutor = new StmtExecutor(desensitizeCtx, desensitizeStmt);
            RuntimeProfile desensitizeProfile = Deencapsulation.invoke(desensitizeExecutor, "buildTopLevelProfile");
            RuntimeProfile desensitizeSummaryProfile = desensitizeProfile.getChild("Summary");
            String desensitizedSqlInProfile = desensitizeSummaryProfile.getInfoString(ProfileManager.SQL_STATEMENT);
            Assertions.assertNotNull(desensitizedSqlInProfile);
            Assertions.assertFalse(desensitizedSqlInProfile.contains("12345"),
                    "Digest mode should desensitize SQL literals in profile");
        } finally {
            Config.enable_sql_desensitize_in_log = oldDesensitize;
        }

        // Case 4: Credential marker path should redact FILES secret.
        ConnectContext markerCtx = UtFrameUtils.createDefaultCtx();
        ConnectContext.threadLocalInfo.set(markerCtx);
        StatementBase markerStmt = SqlParser.parseSingleStatement(
                "SELECT * FROM FILES(\"path\"=\"s3://bucket/data.parquet\", " +
                        "\"aws.s3.secret_key\"=\"PROFILE_SECRET\")",
                SqlModeHelper.MODE_DEFAULT);
        StmtExecutor markerExecutor = new StmtExecutor(markerCtx, markerStmt);
        RuntimeProfile markerProfile = Deencapsulation.invoke(markerExecutor, "buildTopLevelProfile");
        RuntimeProfile markerSummaryProfile = markerProfile.getChild("Summary");
        String markerSqlInProfile = markerSummaryProfile.getInfoString(ProfileManager.SQL_STATEMENT);
        Assertions.assertNotNull(markerSqlInProfile);
        Assertions.assertFalse(markerSqlInProfile.contains("PROFILE_SECRET"));
        Assertions.assertTrue(markerSqlInProfile.contains("***"));
    }

    @Test
    public void testAddRunningQueryDetailRedactsFilesSecretWhenMarkerDetected() {
        boolean oldCollect = Config.enable_collect_query_detail_info;
        Config.enable_collect_query_detail_info = true;
        try {
            ConnectContext ctx = UtFrameUtils.createDefaultCtx();
            ConnectContext.threadLocalInfo.set(ctx);
            UUID queryId = UUIDUtil.genUUID();
            ctx.setQueryId(queryId);
            ctx.setExecutionId(UUIDUtil.toTUniqueId(queryId));
            StatementBase stmt = SqlParser.parseSingleStatement(
                    "SELECT * FROM FILES(\"path\"=\"s3://bucket/data.parquet\", " +
                            "\"aws.s3.secret_key\"=\"DETAIL_SECRET\")",
                    SqlModeHelper.MODE_DEFAULT);
            StmtExecutor executor = new StmtExecutor(ctx, stmt);

            executor.addRunningQueryDetail(stmt);
            QueryDetail queryDetail = ctx.getQueryDetail();
            Assertions.assertNotNull(queryDetail);
            Assertions.assertFalse(queryDetail.getSql().contains("DETAIL_SECRET"));
            Assertions.assertTrue(queryDetail.getSql().contains("***"));
        } finally {
            Config.enable_collect_query_detail_info = oldCollect;
        }
    }

    @Test
    public void testAnalyzeProfileRechecksAccessWhenProfileAppearsAfterAnalysis() throws Exception {
        // The analyzer allows an id whose profile is absent, and a running query publishes its profile every
        // runtime_profile_report_interval -- so one can appear between the analyzer's lookup and the executor's.
        // The executor therefore checks the element it actually serves. This mock is that race: absent on the
        // first lookup (analysis), present on the second (execution).
        RuntimeProfile profile = new RuntimeProfile("Query");
        RuntimeProfile summary = new RuntimeProfile("Summary");
        summary.addInfoString(ProfileManager.QUERY_ID, "raced-query-id");
        summary.addInfoString(ProfileManager.QUERY_TYPE, "Query");
        summary.addInfoString(ProfileManager.USER, "someone_else");
        summary.addInfoString(ProfileManager.SQL_STATEMENT, "select 1");
        profile.addChild(summary);
        ProfileManager.ProfileElement published = ProfileManager.getInstance().createElement(summary, profile);

        new MockUp<ProfileManager>() {
            private int lookups = 0;

            @Mock
            public ProfileManager.ProfileElement getProfileElement(String queryId) {
                return lookups++ == 0 ? null : published;
            }
        };
        new MockUp<Authorizer>() {
            @Mock
            public void checkSystemAction(ConnectContext context, PrivilegeType privilegeType)
                    throws AccessDeniedException {
                throw new AccessDeniedException("Access denied; OPERATE on SYSTEM required");
            }
        };

        Config.authorization_enable_query_profile_access_check = true;
        try {
            ConnectContext ctx = UtFrameUtils.createDefaultCtx();
            ConnectContext.threadLocalInfo.set(ctx);
            UUID queryId = UUIDUtil.genUUID();
            ctx.setQueryId(queryId);
            ctx.setExecutionId(UUIDUtil.toTUniqueId(queryId));
            StatementBase stmt = SqlParser.parseSingleStatement(
                    "ANALYZE PROFILE FROM 'raced-query-id'", SqlModeHelper.MODE_DEFAULT);

            new StmtExecutor(ctx, stmt).execute();

            Assertions.assertTrue(ctx.getState().isError());
            Assertions.assertTrue(ctx.getState().getErrorMessage().contains("Access denied"),
                    ctx.getState().getErrorMessage());
        } finally {
            Config.authorization_enable_query_profile_access_check = false;
        }
    }

    @Test
    public void testExecuteAnalyzeProfileStmtBranchSetsErrorWhenProfileMissing() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ConnectContext.threadLocalInfo.set(ctx);
        UUID queryId = UUIDUtil.genUUID();
        ctx.setQueryId(queryId);
        ctx.setExecutionId(UUIDUtil.toTUniqueId(queryId));
        StatementBase stmt = SqlParser.parseSingleStatement(
                "ANALYZE PROFILE FROM 'missing-query-id'", SqlModeHelper.MODE_DEFAULT);
        StmtExecutor executor = new StmtExecutor(ctx, stmt);

        executor.execute();
        Assertions.assertTrue(ctx.getState().isError());
    }

    @Test
    public void testQueryRetryLoopInvokesHandleQueryStmtOnce() throws Exception {
        int oldRetryTime = Config.max_query_retry_time;
        Config.max_query_retry_time = 1;
        try {
            ConnectContext ctx = UtFrameUtils.createDefaultCtx();
            ConnectContext.threadLocalInfo.set(ctx);
            UUID queryId = UUIDUtil.genUUID();
            ctx.setQueryId(queryId);
            ctx.setExecutionId(UUIDUtil.toTUniqueId(queryId));
            StatementBase stmt = SqlParser.parseSingleStatement("SELECT 1", SqlModeHelper.MODE_DEFAULT);
            StmtExecutor executor = new StmtExecutor(ctx, stmt);

            new MockUp<StatementPlanner>() {
                @Mock
                public static ExecPlan plan(StatementBase ignoredStmt, ConnectContext ignoredCtx) {
                    return buildMinimalExecPlan(1);
                }
            };

            executor.execute();
            Assertions.assertNotNull(ctx.getState());
        } finally {
            Config.max_query_retry_time = oldRetryTime;
        }
    }

    /**
     * A lake metadata-version miss reported before any row reaches the client must degrade into a
     * retry, and that retry has to go through the whole planning flow again: redelivering the old
     * fragments would reuse scan ranges that still name the version BE could not read.
     */
    @Test
    public void testLakeMetaVersionNotFoundReplansAndRetriesWithNewQueryId(@Mocked DefaultCoordinator coordinator)
            throws Exception {
        int oldRetryTime = Config.max_query_retry_time;
        Config.max_query_retry_time = 2;
        try {
            ConnectContext ctx = UtFrameUtils.createDefaultCtx();
            ConnectContext.threadLocalInfo.set(ctx);
            UUID queryId = UUIDUtil.genUUID();
            ctx.setQueryId(queryId);
            ctx.setExecutionId(UUIDUtil.toTUniqueId(queryId));
            // Keep the statement off the FE-side constant fast path so it goes through a coordinator.
            ctx.getSessionVariable().setEnableConstantExecuteInFE(false);
            StatementBase stmt = SqlParser.parseSingleStatement("SELECT 1", SqlModeHelper.MODE_DEFAULT);
            StmtExecutor executor = new StmtExecutor(ctx, stmt);

            // This harness has no leader elected, so keep execute() on the local path.
            new MockUp<StmtExecutor>() {
                @Mock
                public boolean isForwardToLeader() {
                    return false;
                }
            };

            // No warehouse is registered in this harness; the counter is not what is under test.
            new MockUp<WarehouseMetricMgr>() {
                @Mock
                public static void increaseUnfinishedQueries(Long warehouseId, Long delta) {
                }
            };

            PLAN_COUNT.set(0);
            new MockUp<StatementPlanner>() {
                @Mock
                public static ExecPlan plan(StatementBase ignoredStmt, ConnectContext ignoredCtx) {
                    PLAN_COUNT.incrementAndGet();
                    return buildMinimalExecPlan(1);
                }
            };

            new MockUp<DefaultCoordinator.Factory>() {
                @Mock
                public DefaultCoordinator createQueryScheduler(ConnectContext context, List<PlanFragment> fragments,
                                                               List<ScanNode> scanNodes, TDescriptorTable descTable,
                                                               ExecPlan plan) {
                    return coordinator;
                }
            };

            AtomicInteger attempts = new AtomicInteger();
            List<TUniqueId> executionIds = Lists.newArrayList();
            new MockUp<DefaultCoordinator>() {
                @Mock
                public void execWithQueryDeployExecutor(ConnectContext context) {
                    executionIds.add(context.getExecutionId());
                }

                @Mock
                public RowBatch getNext() {
                    if (attempts.incrementAndGet() == 1) {
                        throw new LakeMetaVersionNotFoundException(
                                "lake tablet metadata version not found, tablet_id=10001, partition_id=10002, "
                                        + "version=144847: Not found");
                    }
                    return new RowBatch();
                }
            };

            executor.execute();

            Assertions.assertEquals(2, attempts.get(), "the failed attempt should have been retried");
            // One plan for the first attempt plus a full re-plan for the retry.
            Assertions.assertEquals(2, PLAN_COUNT.get(), "the retry must rebuild the exec plan");
            Assertions.assertEquals(2, executionIds.size());
            Assertions.assertNotEquals(executionIds.get(0), executionIds.get(1),
                    "the retry must run under a new query id");
        } finally {
            Config.max_query_retry_time = oldRetryTime;
        }
    }

    /**
     * A query is retried as long as nothing has reached the client, also when the failed attempt has already produced
     * rows. The client must then get what it gets from a query that did not fail, and the audit log must report the same
     * number of rows and no error.
     */
    @Test
    public void testRetryLeavesNothingOfFailedAttempt(@Mocked DefaultCoordinator coordinator) throws Exception {
        int oldRetryTime = Config.max_query_retry_time;
        Config.max_query_retry_time = 3;
        try {
            for (boolean proxy : new boolean[] {false, true}) {
                SelectOutput expected = runSelect(coordinator, proxy, 0);
                Assertions.assertEquals(1, expected.attempts);
                Assertions.assertEquals(3, expected.returnRows);
                for (int failures : new int[] {1, 2}) {
                    SelectOutput actual = runSelect(coordinator, proxy, failures);
                    Assertions.assertEquals(failures + 1, actual.attempts);
                    Assertions.assertEquals(expected.packets, actual.packets, "proxy=" + proxy);
                    Assertions.assertEquals(expected.returnRows, actual.returnRows, "proxy=" + proxy);
                    Assertions.assertEquals(expected.errorCode, actual.errorCode, "proxy=" + proxy);
                }
            }
        } finally {
            Config.max_query_retry_time = oldRetryTime;
        }
    }

    private static class SelectOutput {
        // with their header, which holds the sequence id, unless the leader returns them to a follower
        List<String> packets = new ArrayList<>();
        long returnRows;
        String errorCode;
        int attempts;
    }

    // Runs a SELECT of three rows in two batches; the first `failures` attempts lose their node after the first batch.
    private static SelectOutput runSelect(DefaultCoordinator coordinator, boolean proxy, int failures) throws Exception {
        ByteArrayOutputStream sent = new ByteArrayOutputStream();
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ctx.mysqlChannel = new MysqlChannel(null) {
            @Override
            public void realNetSend(ByteBuffer buffer) {
                sent.write(buffer.array(), buffer.arrayOffset() + buffer.position(), buffer.remaining());
                buffer.position(buffer.limit());
            }
        };
        ctx.mysqlChannel.setSequenceId(1);
        ConnectContext.threadLocalInfo.set(ctx);
        UUID queryId = UUIDUtil.genUUID();
        ctx.setQueryId(queryId);
        ctx.setExecutionId(UUIDUtil.toTUniqueId(queryId));
        ctx.getSessionVariable().setEnableConstantExecuteInFE(false);
        StmtExecutor executor =
                new StmtExecutor(ctx, SqlParser.parseSingleStatement("SELECT 1", SqlModeHelper.MODE_DEFAULT));
        if (proxy) {
            executor.setProxy();
        }

        new MockUp<StmtExecutor>() {
            @Mock
            public boolean isForwardToLeader() {
                return false;
            }
        };
        new MockUp<WarehouseMetricMgr>() {
            @Mock
            public static void increaseUnfinishedQueries(Long warehouseId, Long delta) {
            }
        };
        new MockUp<StatementPlanner>() {
            @Mock
            public static ExecPlan plan(StatementBase ignoredStmt, ConnectContext ignoredCtx) {
                ExecPlan plan = buildMinimalExecPlan(1);
                plan.getColNames().add("c");
                plan.getOutputExprs().add(new IntLiteral(1));
                return plan;
            }
        };
        new MockUp<DefaultCoordinator.Factory>() {
            @Mock
            public DefaultCoordinator createQueryScheduler(ConnectContext context, List<PlanFragment> fragments,
                                                           List<ScanNode> scanNodes, TDescriptorTable descTable,
                                                           ExecPlan plan) {
                return coordinator;
            }
        };

        AtomicInteger attempts = new AtomicInteger();
        AtomicInteger batches = new AtomicInteger();
        new MockUp<DefaultCoordinator>() {
            @Mock
            public void execWithQueryDeployExecutor(ConnectContext context) {
                attempts.incrementAndGet();
                batches.set(0);
            }

            @Mock
            public RowBatch getNext() throws RpcException {
                if (batches.incrementAndGet() == 1) {
                    return rowBatch(false, "a", "b");
                }
                if (attempts.get() <= failures) {
                    ctx.setErrorCodeOnce("THRIFT_RPC_ERROR");
                    throw new RpcException("127.0.0.1", "the node is gone");
                }
                return rowBatch(true, "c");
            }
        };

        executor.execute();
        Assertions.assertFalse(ctx.getState().isError(), ctx.getState().getErrorMessage());

        SelectOutput output = new SelectOutput();
        output.attempts = attempts.get();
        output.returnRows = ctx.getReturnRows();
        output.errorCode = ctx.getNormalizedErrorCode();
        if (proxy) {
            for (ByteBuffer packet : executor.getProxyResultBuffer()) {
                output.packets.add(StandardCharsets.ISO_8859_1.decode(packet.duplicate()).toString());
            }
        } else {
            ctx.mysqlChannel.flush();
            output.packets.add(sent.toString(StandardCharsets.ISO_8859_1));
        }
        return output;
    }

    private static RowBatch rowBatch(boolean eos, String... rows) {
        TResultBatch resultBatch = new TResultBatch();
        resultBatch.setRows(new ArrayList<>());
        for (String row : rows) {
            resultBatch.getRows().add(ByteBuffer.wrap(row.getBytes(StandardCharsets.UTF_8)));
        }
        RowBatch batch = new RowBatch();
        batch.setBatch(resultBatch);
        batch.setQueryStatistics(new PQueryStatistics());
        batch.setEos(eos);
        return batch;
    }

    /**
     * A range-colocate bucket assignment that went stale between planning and scheduling (a tablet split or merge
     * published in between) fails the attempt before anything is deployed. The statement must be planned again --
     * the new plan sees the current tablets, or a shuffle if the group is being realigned -- and retried.
     */
    @Test
    public void testStaleRangeColocateAssignmentReplansAndRetries(@Mocked DefaultCoordinator coordinator)
            throws Exception {
        int oldRetryTime = Config.max_query_retry_time;
        Config.max_query_retry_time = 2;
        try {
            ConnectContext ctx = UtFrameUtils.createDefaultCtx();
            ConnectContext.threadLocalInfo.set(ctx);
            UUID queryId = UUIDUtil.genUUID();
            ctx.setQueryId(queryId);
            ctx.setExecutionId(UUIDUtil.toTUniqueId(queryId));
            ctx.getSessionVariable().setEnableConstantExecuteInFE(false);
            StatementBase stmt = SqlParser.parseSingleStatement("SELECT 1", SqlModeHelper.MODE_DEFAULT);
            StmtExecutor executor = new StmtExecutor(ctx, stmt);

            new MockUp<StmtExecutor>() {
                @Mock
                public boolean isForwardToLeader() {
                    return false;
                }
            };
            new MockUp<WarehouseMetricMgr>() {
                @Mock
                public static void increaseUnfinishedQueries(Long warehouseId, Long delta) {
                }
            };
            PLAN_COUNT.set(0);
            new MockUp<StatementPlanner>() {
                @Mock
                public static ExecPlan plan(StatementBase ignoredStmt, ConnectContext ignoredCtx) {
                    PLAN_COUNT.incrementAndGet();
                    return buildMinimalExecPlan(1);
                }
            };
            new MockUp<DefaultCoordinator.Factory>() {
                @Mock
                public DefaultCoordinator createQueryScheduler(ConnectContext context, List<PlanFragment> fragments,
                                                               List<ScanNode> scanNodes, TDescriptorTable descTable,
                                                               ExecPlan plan) {
                    return coordinator;
                }
            };

            AtomicInteger attempts = new AtomicInteger();
            List<TUniqueId> executionIds = Lists.newArrayList();
            new MockUp<DefaultCoordinator>() {
                @Mock
                public void execWithQueryDeployExecutor(ConnectContext context) {
                    executionIds.add(context.getExecutionId());
                    if (attempts.incrementAndGet() == 1) {
                        throw new RangeColocateUnalignedException("range colocate group 1 has a stale bucket "
                                + "assignment in physical partition 2");
                    }
                }

                @Mock
                public RowBatch getNext() {
                    return new RowBatch();
                }
            };

            executor.execute();

            Assertions.assertEquals(2, attempts.get(), "the failed attempt should have been retried");
            Assertions.assertEquals(2, PLAN_COUNT.get(), "the retry must rebuild the exec plan");
            Assertions.assertNotEquals(executionIds.get(0), executionIds.get(1),
                    "the retry must run under a new query id");
            Assertions.assertFalse(ctx.getState().isError(), ctx.getState().getErrorMessage());
        } finally {
            Config.max_query_retry_time = oldRetryTime;
        }
    }

    /**
     * A range-colocate group that is stable but still unaligned re-plans into the same failure on every
     * attempt. Bounded by {@code max_query_retry_time}, the statement must still fail -- with the original
     * error, not a retry-exhaustion error -- rather than retry forever.
     */
    @Test
    public void testPersistentlyStaleRangeColocateAssignmentFailsWithTheOriginalError(
            @Mocked DefaultCoordinator coordinator) throws Exception {
        int oldRetryTime = Config.max_query_retry_time;
        Config.max_query_retry_time = 2;
        try {
            ConnectContext ctx = UtFrameUtils.createDefaultCtx();
            ConnectContext.threadLocalInfo.set(ctx);
            UUID queryId = UUIDUtil.genUUID();
            ctx.setQueryId(queryId);
            ctx.setExecutionId(UUIDUtil.toTUniqueId(queryId));
            ctx.getSessionVariable().setEnableConstantExecuteInFE(false);
            StatementBase stmt = SqlParser.parseSingleStatement("SELECT 1", SqlModeHelper.MODE_DEFAULT);
            StmtExecutor executor = new StmtExecutor(ctx, stmt);

            new MockUp<StmtExecutor>() {
                @Mock
                public boolean isForwardToLeader() {
                    return false;
                }
            };
            new MockUp<WarehouseMetricMgr>() {
                @Mock
                public static void increaseUnfinishedQueries(Long warehouseId, Long delta) {
                }
            };
            PLAN_COUNT.set(0);
            new MockUp<StatementPlanner>() {
                @Mock
                public static ExecPlan plan(StatementBase ignoredStmt, ConnectContext ignoredCtx) {
                    PLAN_COUNT.incrementAndGet();
                    return buildMinimalExecPlan(1);
                }
            };
            new MockUp<DefaultCoordinator.Factory>() {
                @Mock
                public DefaultCoordinator createQueryScheduler(ConnectContext context, List<PlanFragment> fragments,
                                                               List<ScanNode> scanNodes, TDescriptorTable descTable,
                                                               ExecPlan plan) {
                    return coordinator;
                }
            };

            AtomicInteger attempts = new AtomicInteger();
            List<TUniqueId> executionIds = Lists.newArrayList();
            new MockUp<DefaultCoordinator>() {
                @Mock
                public void execWithQueryDeployExecutor(ConnectContext context) {
                    executionIds.add(context.getExecutionId());
                    attempts.incrementAndGet();
                    throw new RangeColocateUnalignedException("range colocate group 1 has a stale bucket "
                            + "assignment in physical partition 2");
                }

                @Mock
                public RowBatch getNext() {
                    return new RowBatch();
                }
            };

            executor.execute();

            Assertions.assertEquals(2, attempts.get(), "the statement is attempted max_query_retry_time times");
            Assertions.assertEquals(2, PLAN_COUNT.get(),
                    "every retry is re-planned, and there is no retry after the last attempt");
            Assertions.assertTrue(ctx.getState().isError());
            Assertions.assertTrue(ctx.getState().getErrorMessage().contains("stale bucket assignment"),
                    ctx.getState().getErrorMessage());
        } finally {
            Config.max_query_retry_time = oldRetryTime;
        }
    }

    /**
     * The reverse ordering of the guard in DefaultCoordinator: the retryable failure is recorded
     * first and the KILL lands afterwards, so queryStatus still holds the retryable code. The retry
     * must be refused anyway -- a cancellation that reached this statement is terminal, otherwise a
     * KILL would silently start a second, full execution of the query the user just stopped.
     */
    @Test
    public void testCancelledStatementIsNotRetriedAfterARetryableFailure(@Mocked DefaultCoordinator coordinator)
            throws Exception {
        int oldRetryTime = Config.max_query_retry_time;
        Config.max_query_retry_time = 2;
        try {
            ConnectContext ctx = UtFrameUtils.createDefaultCtx();
            ConnectContext.threadLocalInfo.set(ctx);
            UUID queryId = UUIDUtil.genUUID();
            ctx.setQueryId(queryId);
            ctx.setExecutionId(UUIDUtil.toTUniqueId(queryId));
            ctx.getSessionVariable().setEnableConstantExecuteInFE(false);
            StatementBase stmt = SqlParser.parseSingleStatement("SELECT 1", SqlModeHelper.MODE_DEFAULT);
            StmtExecutor executor = new StmtExecutor(ctx, stmt);

            new MockUp<StmtExecutor>() {
                @Mock
                public boolean isForwardToLeader() {
                    return false;
                }
            };
            new MockUp<WarehouseMetricMgr>() {
                @Mock
                public static void increaseUnfinishedQueries(Long warehouseId, Long delta) {
                }
            };
            PLAN_COUNT.set(0);
            new MockUp<StatementPlanner>() {
                @Mock
                public static ExecPlan plan(StatementBase ignoredStmt, ConnectContext ignoredCtx) {
                    PLAN_COUNT.incrementAndGet();
                    return buildMinimalExecPlan(1);
                }
            };
            new MockUp<DefaultCoordinator.Factory>() {
                @Mock
                public DefaultCoordinator createQueryScheduler(ConnectContext context, List<PlanFragment> fragments,
                                                               List<ScanNode> scanNodes, TDescriptorTable descTable,
                                                               ExecPlan plan) {
                    return coordinator;
                }
            };

            AtomicInteger attempts = new AtomicInteger();
            new MockUp<DefaultCoordinator>() {
                @Mock
                public RowBatch getNext() {
                    attempts.incrementAndGet();
                    // The KILL lands while this fragment is failing, i.e. after the retryable status.
                    executor.cancel("killed by user");
                    throw new LakeMetaVersionNotFoundException(
                            "lake tablet metadata version not found, tablet_id=10001, partition_id=10002, "
                                    + "version=144847: Not found");
                }
            };

            executor.execute();

            Assertions.assertEquals(1, attempts.get(), "a cancelled statement must not be retried");
        } finally {
            Config.max_query_retry_time = oldRetryTime;
        }
    }

    /**
     * The narrow window after the retry gate accepts: the finally block still does real work
     * (profile cleanup, compute-resource re-acquisition) before the next attempt deploys, and a KILL
     * landing there used to be missed entirely -- the loop reset the query id and handed a fresh
     * coordinator to a query the user had already stopped. The start of each retry must re-observe it.
     */
    @Test
    public void testCancellationDuringTheRetryWindowStopsTheRedeploy(@Mocked DefaultCoordinator coordinator)
            throws Exception {
        int oldRetryTime = Config.max_query_retry_time;
        Config.max_query_retry_time = 2;
        try {
            ConnectContext ctx = UtFrameUtils.createDefaultCtx();
            ConnectContext.threadLocalInfo.set(ctx);
            UUID queryId = UUIDUtil.genUUID();
            ctx.setQueryId(queryId);
            ctx.setExecutionId(UUIDUtil.toTUniqueId(queryId));
            ctx.getSessionVariable().setEnableConstantExecuteInFE(false);
            StatementBase stmt = SqlParser.parseSingleStatement("SELECT 1", SqlModeHelper.MODE_DEFAULT);
            StmtExecutor executor = new StmtExecutor(ctx, stmt);

            new MockUp<StmtExecutor>() {
                @Mock
                public boolean isForwardToLeader() {
                    return false;
                }
            };
            new MockUp<WarehouseMetricMgr>() {
                @Mock
                public static void increaseUnfinishedQueries(Long warehouseId, Long delta) {
                }
            };
            PLAN_COUNT.set(0);
            new MockUp<StatementPlanner>() {
                @Mock
                public static ExecPlan plan(StatementBase ignoredStmt, ConnectContext ignoredCtx) {
                    PLAN_COUNT.incrementAndGet();
                    return buildMinimalExecPlan(1);
                }
            };
            new MockUp<DefaultCoordinator.Factory>() {
                @Mock
                public DefaultCoordinator createQueryScheduler(ConnectContext context, List<PlanFragment> fragments,
                                                               List<ScanNode> scanNodes, TDescriptorTable descTable,
                                                               ExecPlan plan) {
                    return coordinator;
                }
            };
            // Runs in the retry window: after the gate accepted, before the next attempt deploys.
            new MockUp<ConnectContext>() {
                @Mock
                public void ensureCurrentComputeResourceAvailable() {
                    executor.cancel("killed by user");
                }
            };

            AtomicInteger attempts = new AtomicInteger();
            new MockUp<DefaultCoordinator>() {
                @Mock
                public RowBatch getNext() {
                    attempts.incrementAndGet();
                    throw new LakeMetaVersionNotFoundException(
                            "lake tablet metadata version not found, tablet_id=10001, partition_id=10002, "
                                    + "version=144847: Not found");
                }
            };

            executor.execute();

            Assertions.assertEquals(1, attempts.get(),
                    "a KILL landing in the retry window must stop the redeploy");
        } finally {
            Config.max_query_retry_time = oldRetryTime;
        }
    }

    @Test
    public void testInsertNoRowsForHiveLikeTableSetsOk(@Mocked DefaultCoordinator coordinator) throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ConnectContext.threadLocalInfo.set(ctx);
        UUID queryId = UUIDUtil.genUUID();
        ctx.setQueryId(queryId);
        ctx.setExecutionId(UUIDUtil.toTUniqueId(queryId));
        InsertStmt stmt = (InsertStmt) SqlParser.parseSingleStatement(
                "INSERT INTO t0 SELECT 1 WHERE FALSE", SqlModeHelper.MODE_DEFAULT);
        StmtExecutor executor = new StmtExecutor(ctx, stmt);

        Table targetTable = tableWithTraits(Table.TableType.HIVE, HiveTable.WRITE_TRAITS);
        new MockUp<InsertStmt>() {
            @Mock
            public Table getTargetTable() {
                return targetTable;
            }
        };

        ExecPlan execPlan = buildMinimalExecPlan(1);
        new MockUp<DefaultCoordinator.Factory>() {
            @Mock
            public DefaultCoordinator createInsertScheduler(ConnectContext context, List<PlanFragment> fragments,
                                                            List<ScanNode> scanNodes,
                                                            TDescriptorTable descTable, ExecPlan plan) {
                return coordinator;
            }
        };
        new MockUp<DefaultCoordinator>() {
            @Mock
            public void setLoadJobType(com.starrocks.thrift.TLoadJobType loadJobType) {
            }

            @Mock
            public void setLoadJobId(Long jobId) {
            }

            @Mock
            public void exec() {
            }

            @Mock
            public boolean join(int timeoutSecond) {
                return true;
            }

            @Mock
            public boolean isDone() {
                return true;
            }

            @Mock
            public Status getExecStatus() {
                return new Status();
            }

            @Mock
            public java.util.Map<String, String> getLoadCounters() {
                return new HashMap<>();
            }

            @Mock
            public String getTrackingUrl() {
                return "";
            }
        };

        executor.handleDMLStmt(execPlan, stmt);
        Assertions.assertEquals(MysqlStateType.OK, ctx.getState().getStateType());
    }

    @Test
    public void testInsertFilteredRowsRecordSessionWarning(@Mocked DefaultCoordinator coordinator) throws Exception {
        MetricRepo.init(); // handleDMLStmt bumps MetricRepo counters before the sink runs
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ConnectContext.threadLocalInfo.set(ctx);
        UUID queryId = UUIDUtil.genUUID();
        ctx.setQueryId(queryId);
        ctx.setExecutionId(UUIDUtil.toTUniqueId(queryId));
        // let the filtered rows pass the ratio check instead of failing the INSERT
        ctx.getSessionVariable().setInsertMaxFilterRatio(1);
        InsertStmt stmt = (InsertStmt) SqlParser.parseSingleStatement(
                "INSERT INTO t0 SELECT 1", SqlModeHelper.MODE_DEFAULT);
        StmtExecutor executor = new StmtExecutor(ctx, stmt);

        // A blackhole table skips FE transaction begin/commit entirely, keeping the harness on the
        // shared load-counters tail where the 1265 warning is recorded.
        Table targetTable = tableWithTraits(Table.TableType.BLACKHOLE, BlackHoleTable.WRITE_TRAITS);
        new MockUp<InsertStmt>() {
            @Mock
            public Table getTargetTable() {
                return targetTable;
            }
        };

        ExecPlan execPlan = buildMinimalExecPlan(1);
        new MockUp<DefaultCoordinator.Factory>() {
            @Mock
            public DefaultCoordinator createInsertScheduler(ConnectContext context, List<PlanFragment> fragments,
                                                            List<ScanNode> scanNodes,
                                                            TDescriptorTable descTable, ExecPlan plan) {
                return coordinator;
            }
        };
        new MockUp<DefaultCoordinator>() {
            @Mock
            public void setLoadJobType(com.starrocks.thrift.TLoadJobType loadJobType) {
            }

            @Mock
            public void setLoadJobId(Long jobId) {
            }

            @Mock
            public void exec() {
            }

            @Mock
            public boolean join(int timeoutSecond) {
                return true;
            }

            @Mock
            public boolean isDone() {
                return true;
            }

            @Mock
            public Status getExecStatus() {
                return new Status();
            }

            @Mock
            public java.util.Map<String, String> getLoadCounters() {
                HashMap<String, String> counters = new HashMap<>();
                counters.put(LoadEtlTask.DPP_NORMAL_ALL, "2");
                counters.put(LoadEtlTask.DPP_ABNORMAL_ALL, "3");
                return counters;
            }

            @Mock
            public String getTrackingUrl() {
                return "http://be:8040/api/_load_error_log";
            }
        };

        executor.handleDMLStmt(execPlan, stmt);

        // The INSERT succeeds and the filtered rows are surfaced as a session 1265 warning so
        // SHOW WARNINGS can read the detail back (the OK packet only carries the count).
        Assertions.assertEquals(MysqlStateType.OK, ctx.getState().getStateType());
        Assertions.assertEquals(1, ctx.getWarnings().size());
        QueryWarning warning = ctx.getWarnings().get(0);
        Assertions.assertEquals("Warning", warning.getLevel());
        Assertions.assertEquals("1265", warning.getCode());
        Assertions.assertEquals("3 row(s) filtered or substituted to NULL during load; "
                + "tracking_url=http://be:8040/api/_load_error_log", warning.getMessage());
    }

    @Test
    public void testInsertIntoFilesSinkFailureDoesNotAbortFeTransaction(
            @Mocked DefaultCoordinator coordinator) throws Exception {
        // An INSERT INTO FILES(...) sink targets a TableFunctionTable, which begins no FE
        // transaction (see the transaction-begin skip in handleDMLStmt) and resolves no real Database.
        // When the sink fails at runtime, the abort branch must NOT call
        // transactionMgr.abortTransaction(database.getId(), ...): there is no txn to abort, and in
        // production `database` is null so that call previously threw a (swallowed) NPE.
        MetricRepo.init(); // handleDMLStmt bumps MetricRepo counters before the sink runs
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ConnectContext.threadLocalInfo.set(ctx);
        UUID queryId = UUIDUtil.genUUID();
        ctx.setQueryId(queryId);
        ctx.setExecutionId(UUIDUtil.toTUniqueId(queryId));
        InsertStmt stmt = (InsertStmt) SqlParser.parseSingleStatement(
                "INSERT INTO t0 SELECT 1", SqlModeHelper.MODE_DEFAULT);
        StmtExecutor executor = new StmtExecutor(ctx, stmt);

        Table targetTable = tableWithTraits(Table.TableType.TABLE_FUNCTION, TableFunctionTable.WRITE_TRAITS);
        new MockUp<InsertStmt>() {
            @Mock
            public Table getTargetTable() {
                return targetTable;
            }
        };

        // A non-null database makes the (previously buggy) abort branch observable: before the fix it
        // would call abortTransaction; after the fix the table-function branch skips it. In production
        // getDb returns null for a files sink, which is what produced the NPE.
        new MockUp<MetadataMgr>() {
            @Mock
            public Database getDb(ConnectContext context, String catalogName, String dbName) {
                return new Database(10001L, "test_files_db");
            }
        };

        AtomicInteger abortCount = new AtomicInteger(0);
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public void abortTransaction(long dbId, long transactionId, String reason,
                                         List<TabletCommitInfo> finishedTablets,
                                         List<TabletFailInfo> failedTablets,
                                         TxnCommitAttachment txnCommitAttachment) {
                abortCount.incrementAndGet();
            }
        };

        ExecPlan execPlan = buildMinimalExecPlan(1);
        new MockUp<DefaultCoordinator.Factory>() {
            @Mock
            public DefaultCoordinator createInsertScheduler(ConnectContext context, List<PlanFragment> fragments,
                                                            List<ScanNode> scanNodes,
                                                            TDescriptorTable descTable, ExecPlan plan) {
                return coordinator;
            }
        };
        new MockUp<DefaultCoordinator>() {
            @Mock
            public void setLoadJobType(com.starrocks.thrift.TLoadJobType loadJobType) {
            }

            @Mock
            public void setLoadJobId(Long jobId) {
            }

            @Mock
            public void exec() {
                // Mimic the sink failing at runtime (e.g. "The specified bucket does not exist").
                throw new RuntimeException(
                        "S3: Fail to create multipart upload for object: The specified bucket does not exist");
            }

            @Mock
            public String getTrackingUrl() {
                return "";
            }
        };

        Exception ex = Assertions.assertThrows(Exception.class, () -> executor.handleDMLStmt(execPlan, stmt));
        // The original sink error must still surface to the caller.
        Assertions.assertTrue(ex.getMessage() != null && ex.getMessage().contains("The specified bucket does not exist"),
                "expected original sink error to propagate, got: " + ex.getMessage());
        // No FE transaction abort must be attempted for a table function (INSERT INTO FILES) sink.
        Assertions.assertEquals(0, abortCount.get());
    }

    @Test
    public void testInsertIntoFilesChecksFileNamePrefixBeforeWriting(
            @Mocked DefaultCoordinator coordinator) throws Exception {
        // An unload with file_name_prefix writes names without the query id. It must find out that an earlier
        // unload already wrote files with that prefix, or that another one is still writing them, before any
        // fragment starts, not after it overwrote them.
        MetricRepo.init();
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ConnectContext.threadLocalInfo.set(ctx);
        InsertStmt stmt = (InsertStmt) SqlParser.parseSingleStatement(
                "INSERT INTO t0 SELECT 1", SqlModeHelper.MODE_DEFAULT);

        Map<String, String> properties = new HashMap<>();
        properties.put("path", "hdfs://127.0.0.1:9000/unload/");
        properties.put("format", "csv");
        properties.put("file_name_prefix", "orders_");
        TableFunctionTable targetTable = new TableFunctionTable(
                List.of(new Column("k1", IntegerType.INT)), properties, new SessionVariable());
        new MockUp<InsertStmt>() {
            @Mock
            public Table getTargetTable() {
                return targetTable;
            }
        };
        new MockUp<MetadataMgr>() {
            @Mock
            public Database getDb(ConnectContext context, String catalogName, String dbName) {
                return null;
            }
        };

        List<String> listedPatterns = new ArrayList<>();
        List<FileStatus> existingFiles = new ArrayList<>();
        new MockUp<HdfsUtil>() {
            @Mock
            public List<FileStatus> listFileMeta(String path, Map<String, String> props, boolean skipDir) {
                listedPatterns.add(path);
                return existingFiles;
            }
        };

        ExecPlan execPlan = buildMinimalExecPlan(1);
        new MockUp<DefaultCoordinator.Factory>() {
            @Mock
            public DefaultCoordinator createInsertScheduler(ConnectContext context, List<PlanFragment> fragments,
                                                            List<ScanNode> scanNodes,
                                                            TDescriptorTable descTable, ExecPlan plan) {
                return coordinator;
            }
        };
        AtomicInteger execCount = new AtomicInteger(0);
        new MockUp<DefaultCoordinator>() {
            @Mock
            public void setLoadJobType(com.starrocks.thrift.TLoadJobType loadJobType) {
            }

            @Mock
            public void setLoadJobId(Long jobId) {
            }

            @Mock
            public void exec() {
                execCount.incrementAndGet();
                throw new RuntimeException("fragments started");
            }

            @Mock
            public String getTrackingUrl() {
                return "";
            }
        };

        // an earlier unload left orders_0.csv: the statement fails and no fragment starts
        existingFiles.add(new FileStatus(10, false, 1, 1024, 0,
                new Path("hdfs://127.0.0.1:9000/unload/orders_0.csv")));
        UUID queryId = UUIDUtil.genUUID();
        ctx.setQueryId(queryId);
        ctx.setExecutionId(UUIDUtil.toTUniqueId(queryId));
        Exception ex = Assertions.assertThrows(Exception.class,
                () -> new StmtExecutor(ctx, stmt).handleDMLStmt(execPlan, stmt));
        Assertions.assertTrue(ex.getMessage() != null && ex.getMessage().contains(
                "file_name_prefix \"orders_\" is already used under \"hdfs://127.0.0.1:9000/unload/\""),
                "expected the prefix check to fail the unload, got: " + ex.getMessage());
        Assertions.assertEquals(0, execCount.get());
        Assertions.assertEquals(List.of("hdfs://127.0.0.1:9000/unload/orders_*"), listedPatterns);

        // another unload with the prefix is still writing under the path: no fragment starts
        existingFiles.clear();
        TableFunctionTable running = new TableFunctionTable(
                List.of(new Column("k1", IntegerType.INT)), properties, new SessionVariable());
        Assertions.assertTrue(running.claimFileNamePrefix());
        try {
            queryId = UUIDUtil.genUUID();
            ctx.setQueryId(queryId);
            ctx.setExecutionId(UUIDUtil.toTUniqueId(queryId));
            ex = Assertions.assertThrows(Exception.class,
                    () -> new StmtExecutor(ctx, stmt).handleDMLStmt(execPlan, stmt));
            Assertions.assertTrue(ex.getMessage() != null && ex.getMessage().contains(
                    "another unload is writing under \"hdfs://127.0.0.1:9000/unload/\" with file_name_prefix \"orders_\""),
                    "expected the running unload to block this one, got: " + ex.getMessage());
            Assertions.assertEquals(0, execCount.get());
        } finally {
            running.releaseFileNamePrefix();
        }

        // nothing is named with the prefix: the fragments start
        queryId = UUIDUtil.genUUID();
        ctx.setQueryId(queryId);
        ctx.setExecutionId(UUIDUtil.toTUniqueId(queryId));
        ex = Assertions.assertThrows(Exception.class, () -> new StmtExecutor(ctx, stmt).handleDMLStmt(execPlan, stmt));
        Assertions.assertTrue(ex.getMessage() != null && ex.getMessage().contains("fragments started"),
                "expected the unload to reach the coordinator, got: " + ex.getMessage());
        Assertions.assertEquals(1, execCount.get());

        // whatever the outcome, the statement released its claim on the path and prefix
        TableFunctionTable next = new TableFunctionTable(
                List.of(new Column("k1", IntegerType.INT)), properties, new SessionVariable());
        Assertions.assertTrue(next.claimFileNamePrefix());
        next.releaseFileNamePrefix();
    }

    // How the writers of the failed unload in runFailedInsertIntoFilesWithFileNamePrefix answer the wait.
    private interface WritersStopWait {
        boolean waitForWritersToStop() throws InterruptedException;
    }

    @Test
    public void testInsertIntoFilesKeepsFileNamePrefixUntilWritersStop(
            @Mocked DefaultCoordinator coordinator) throws Exception {
        // A failed unload with file_name_prefix has only asked its writers to stop, and they delete the files they
        // committed by name. Until they report that they stopped, another unload with the prefix must be refused,
        // not allowed to write files these writers may still delete.
        runFailedInsertIntoFilesWithFileNamePrefix(coordinator, () -> true);
    }

    @Test
    public void testInsertIntoFilesReleasesFileNamePrefixWhenWaitTimesOut(
            @Mocked DefaultCoordinator coordinator) throws Exception {
        // the wait is bounded: the statement returns although some writers have not reported, and frees the prefix
        runFailedInsertIntoFilesWithFileNamePrefix(coordinator, () -> false);
    }

    @Test
    public void testInsertIntoFilesReleasesFileNamePrefixWhenWaitIsInterrupted(
            @Mocked DefaultCoordinator coordinator) throws Exception {
        try {
            runFailedInsertIntoFilesWithFileNamePrefix(coordinator, () -> {
                throw new InterruptedException("interrupted by test");
            });
            // the statement frees the prefix and keeps the interrupt for its caller
            Assertions.assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }

    private void runFailedInsertIntoFilesWithFileNamePrefix(DefaultCoordinator coordinator,
                                                             WritersStopWait writersStopWait) throws Exception {
        MetricRepo.init();
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ConnectContext.threadLocalInfo.set(ctx);
        UUID queryId = UUIDUtil.genUUID();
        ctx.setQueryId(queryId);
        ctx.setExecutionId(UUIDUtil.toTUniqueId(queryId));
        InsertStmt stmt = (InsertStmt) SqlParser.parseSingleStatement(
                "INSERT INTO t0 SELECT 1", SqlModeHelper.MODE_DEFAULT);

        Map<String, String> properties = new HashMap<>();
        properties.put("path", "hdfs://127.0.0.1:9000/unload/");
        properties.put("format", "csv");
        properties.put("file_name_prefix", "orders_");
        TableFunctionTable targetTable = new TableFunctionTable(
                List.of(new Column("k1", IntegerType.INT)), properties, new SessionVariable());
        new MockUp<InsertStmt>() {
            @Mock
            public Table getTargetTable() {
                return targetTable;
            }
        };
        new MockUp<MetadataMgr>() {
            @Mock
            public Database getDb(ConnectContext context, String catalogName, String dbName) {
                return null;
            }
        };
        new MockUp<HdfsUtil>() {
            @Mock
            public List<FileStatus> listFileMeta(String path, Map<String, String> props, boolean skipDir) {
                return new ArrayList<>();
            }
        };

        ExecPlan execPlan = buildMinimalExecPlan(1);
        new MockUp<DefaultCoordinator.Factory>() {
            @Mock
            public DefaultCoordinator createInsertScheduler(ConnectContext context, List<PlanFragment> fragments,
                                                            List<ScanNode> scanNodes,
                                                            TDescriptorTable descTable, ExecPlan plan) {
                return coordinator;
            }
        };
        AtomicLong waitedForMs = new AtomicLong(-1);
        AtomicReference<String> claimWhileWaiting = new AtomicReference<>();
        new MockUp<DefaultCoordinator>() {
            @Mock
            public void setLoadJobType(com.starrocks.thrift.TLoadJobType loadJobType) {
            }

            @Mock
            public void setLoadJobId(Long jobId) {
            }

            @Mock
            public void exec() {
                throw new RuntimeException("a fragment failed");
            }

            @Mock
            public boolean waitForTableFunctionTableSinksToStop(long timeoutMs) throws InterruptedException {
                waitedForMs.set(timeoutMs);
                TableFunctionTable another = new TableFunctionTable(
                        List.of(new Column("k1", IntegerType.INT)), properties, new SessionVariable());
                try {
                    another.claimFileNamePrefix();
                    another.releaseFileNamePrefix();
                    claimWhileWaiting.set("claimed");
                } catch (StarRocksException e) {
                    claimWhileWaiting.set(e.getMessage());
                }
                return writersStopWait.waitForWritersToStop();
            }

            @Mock
            public String getTrackingUrl() {
                return "";
            }
        };

        Exception ex = Assertions.assertThrows(Exception.class,
                () -> new StmtExecutor(ctx, stmt).handleDMLStmt(execPlan, stmt));
        Assertions.assertTrue(ex.getMessage() != null && ex.getMessage().contains("a fragment failed"),
                "expected the fragment error, got: " + ex.getMessage());
        // the statement waited for its writers while it still held the path and prefix
        Assertions.assertTrue(waitedForMs.get() > 0, "waited " + waitedForMs.get());
        Assertions.assertTrue(claimWhileWaiting.get() != null && claimWhileWaiting.get().contains(
                "another unload is writing under \"hdfs://127.0.0.1:9000/unload/\" with file_name_prefix \"orders_\""),
                "expected the claim to be held while waiting, got: " + claimWhileWaiting.get());

        // once the statement returned, the path and prefix are free again
        TableFunctionTable next = new TableFunctionTable(
                List.of(new Column("k1", IntegerType.INT)), properties, new SessionVariable());
        Assertions.assertTrue(next.claimFileNamePrefix());
        next.releaseFileNamePrefix();
    }

    @Test
    public void testShadowRewriteWaitsForPublishOnlyForTheVisibleWaitTimeout(
            @Mocked DefaultCoordinator coordinator, @Mocked InsertLoadJob loadJob) throws Exception {
        // A shadow rewrite runs on the schema change scheduler thread, and its job waits for a committed rewrite
        // on later scheduler ticks. A publish that does not finish must not keep that thread, and every other
        // schema change behind it, until the INSERT deadline, even with sync publish on.
        AtomicLong requestedWaitMs = new AtomicLong();
        ConnectContext ctx = runInsertWhosePublishDoesNotFinish(true, coordinator, loadJob, requestedWaitMs);

        Assertions.assertEquals(1000L, requestedWaitMs.get());
        Assertions.assertEquals(MysqlStateType.OK, ctx.getState().getStateType());
        Assertions.assertTrue(ctx.getState().getInfoMessage().contains("'status':'COMMITTED'"),
                ctx.getState().getInfoMessage());
    }

    @Test
    public void testInsertWaitsForPublishUntilItsDeadlineWithSyncPublish(
            @Mocked DefaultCoordinator coordinator, @Mocked InsertLoadJob loadJob) throws Exception {
        AtomicLong requestedWaitMs = new AtomicLong();
        ConnectContext ctx = runInsertWhosePublishDoesNotFinish(false, coordinator, loadJob, requestedWaitMs);

        // Sync publish keeps a plain INSERT waiting until its deadline, an hour away, not for the 1s visible wait.
        Assertions.assertTrue(requestedWaitMs.get() > 3_500_000L, "requested publish wait " + requestedWaitMs.get());
        Assertions.assertEquals(MysqlStateType.OK, ctx.getState().getStateType());
    }

    /**
     * Runs an INSERT into an OLAP table whose transaction commits but never becomes visible, with sync publish on,
     * an INSERT timeout of an hour and a visible wait timeout of one second. The faked waiter returns at once and
     * adds every timeout it is asked to wait for to {@code requestedWaitMs}, which is therefore how long the INSERT
     * would have waited for the publish.
     */
    private ConnectContext runInsertWhosePublishDoesNotFinish(boolean shadowRewrite, DefaultCoordinator coordinator,
                                                              InsertLoadJob loadJob, AtomicLong requestedWaitMs)
            throws Exception {
        MetricRepo.init(); // handleDMLStmt bumps MetricRepo counters
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ConnectContext.threadLocalInfo.set(ctx);
        UUID queryId = UUIDUtil.genUUID();
        ctx.setQueryId(queryId);
        ctx.setExecutionId(UUIDUtil.toTUniqueId(queryId));
        ctx.getSessionVariable().setInsertTimeoutS(3600);
        ctx.getSessionVariable().setTransactionVisibleWaitTimeout(1);

        long dbId = 10002L;
        long txnId = 10003L;
        InsertStmt stmt = (InsertStmt) SqlParser.parseSingleStatement(
                "INSERT INTO t0 SELECT 1", SqlModeHelper.MODE_DEFAULT);
        stmt.setTxnId(txnId);
        stmt.setShadowRewrite(shadowRewrite);
        StmtExecutor executor = new StmtExecutor(ctx, stmt);

        OlapTable targetTable = new OlapTable();
        new MockUp<InsertStmt>() {
            @Mock
            public Table getTargetTable() {
                return targetTable;
            }
        };
        new MockUp<MetadataMgr>() {
            @Mock
            public Database getDb(ConnectContext context, String catalogName, String dbName) {
                return new Database(dbId, "publish_wait_db");
            }
        };

        TransactionState txnState = new TransactionState(dbId, List.of(targetTable.getId()), txnId,
                "publish_wait_label", null, TransactionState.LoadJobSourceType.INSERT_STREAMING, null, -1L,
                3600_000L);
        VisibleStateWaiter waiter = Deencapsulation.newInstance(VisibleStateWaiter.class, txnState);
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public TransactionState getTransactionState(long dbId, long transactionId) {
                return txnState;
            }

            @Mock
            public VisibleStateWaiter retryCommitOnRateLimitExceeded(Database db, long transactionId,
                                                                     List<TabletCommitInfo> tabletCommitInfos,
                                                                     List<TabletFailInfo> tabletFailInfos,
                                                                     TxnCommitAttachment txnCommitAttachment,
                                                                     long timeoutMs) {
                return waiter;
            }

            @Mock
            public String getTxnPublishTimeoutDebugInfo(long dbId, long txnId) {
                return "";
            }
        };
        new MockUp<VisibleStateWaiter>() {
            @Mock
            public boolean await(long timeout, TimeUnit unit) {
                requestedWaitMs.addAndGet(unit.toMillis(timeout));
                return false;
            }
        };
        // This FE stays the leader while the INSERT waits.
        new MockUp<GlobalStateMgr>() {
            @Mock
            public boolean shouldStopPublishWaitAfterCommit() {
                return false;
            }
        };
        new MockUp<LoadMgr>() {
            @Mock
            public InsertLoadJob registerInsertLoadJob(String label, String dbName, long tableId, long txnId,
                                                       String loadId, String user, EtlJobType jobType,
                                                       long createTimestamp, LoadMgr.EstimateStats estimateStats,
                                                       long timeout, long warehouseId, Coordinator coordinator,
                                                       InsertLoadTxnCallback insertLoadTxnCallback) {
                return loadJob;
            }

            @Mock
            public void recordFinishedOrCancelledLoadJob(long jobId, EtlJobType jobType, String failMsg,
                                                         String trackingUrl) {
            }
        };
        new MockUp<GlobalLoadJobListenerBus>() {
            @Mock
            public void onDMLStmtJobTransactionFinish(TransactionState transactionState, Database db, Table table,
                                                      DmlType dmlType) {
            }
        };

        ExecPlan execPlan = buildMinimalExecPlan(1);
        new MockUp<DefaultCoordinator.Factory>() {
            @Mock
            public DefaultCoordinator createInsertScheduler(ConnectContext context, List<PlanFragment> fragments,
                                                            List<ScanNode> scanNodes,
                                                            TDescriptorTable descTable, ExecPlan plan) {
                return coordinator;
            }
        };
        new MockUp<DefaultCoordinator>() {
            @Mock
            public void setLoadJobType(com.starrocks.thrift.TLoadJobType loadJobType) {
            }

            @Mock
            public void setLoadJobId(Long jobId) {
            }

            @Mock
            public void exec() {
            }

            @Mock
            public boolean join(int timeoutSecond) {
                return true;
            }

            @Mock
            public boolean isDone() {
                return true;
            }

            @Mock
            public Status getExecStatus() {
                return new Status();
            }

            @Mock
            public java.util.Map<String, String> getLoadCounters() {
                HashMap<String, String> counters = new HashMap<>();
                counters.put(LoadEtlTask.DPP_NORMAL_ALL, "1");
                return counters;
            }

            @Mock
            public List<com.starrocks.thrift.TTabletCommitInfo> getCommitInfos() {
                return Collections.emptyList();
            }

            @Mock
            public List<com.starrocks.thrift.TTabletFailInfo> getFailInfos() {
                return Collections.emptyList();
            }

            @Mock
            public String getTrackingUrl() {
                return "";
            }
        };

        boolean syncPublish = Config.enable_sync_publish;
        Config.enable_sync_publish = true;
        try {
            executor.handleDMLStmt(execPlan, stmt);
        } finally {
            Config.enable_sync_publish = syncPublish;
        }
        return ctx;
    }

    @Test
    public void testPlannerFailurePathUsesRedactedSqlWithoutPrivateMocking() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ConnectContext.threadLocalInfo.set(ctx);
        UUID queryId = UUIDUtil.genUUID();
        ctx.setQueryId(queryId);
        ctx.setExecutionId(UUIDUtil.toTUniqueId(queryId));
        StatementBase stmt = SqlParser.parseSingleStatement(
                "SELECT * FROM FILES(\"path\"=\"s3://bucket/data.parquet\", " +
                        "\"aws.s3.secret_key\"=\"PLANNER_SECRET\")",
                SqlModeHelper.MODE_DEFAULT);
        StmtExecutor executor = new StmtExecutor(ctx, stmt);

        new MockUp<StatementPlanner>() {
            @Mock
            public static ExecPlan plan(StatementBase ignoredStmt, ConnectContext ignoredCtx) {
                throw new StarRocksPlannerException(ErrorType.INTERNAL_ERROR, "mock planner failure");
            }
        };

        executor.execute();
        String redacted = executor.getRedactedOriginStmtInString();
        Assertions.assertTrue(ctx.getState().isError());
        Assertions.assertFalse(redacted.contains("PLANNER_SECRET"));
        Assertions.assertTrue(redacted.contains("***"));
    }

    @Test
    public void testLargeInPredicateFailurePathUsesRedactedSqlWithoutPrivateMocking() {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ConnectContext.threadLocalInfo.set(ctx);
        UUID queryId = UUIDUtil.genUUID();
        ctx.setQueryId(queryId);
        ctx.setExecutionId(UUIDUtil.toTUniqueId(queryId));
        StatementBase stmt = SqlParser.parseSingleStatement(
                "SELECT * FROM FILES(\"path\"=\"s3://bucket/data.parquet\", " +
                        "\"aws.s3.secret_key\"=\"LARGE_IN_SECRET\")",
                SqlModeHelper.MODE_DEFAULT);
        StmtExecutor executor = new StmtExecutor(ctx, stmt);

        new MockUp<StatementPlanner>() {
            @Mock
            public static ExecPlan plan(StatementBase ignoredStmt, ConnectContext ignoredCtx) {
                throw new LargeInPredicateException("mock large in failure");
            }
        };

        Assertions.assertThrows(LargeInPredicateException.class, executor::execute);
        String redacted = executor.getRedactedOriginStmtInString();
        Assertions.assertFalse(redacted.contains("LARGE_IN_SECRET"));
        Assertions.assertTrue(redacted.contains("***"));
    }

    @Test
    public void testHandleDdlStmtLogsRedactedSqlOnQueryStateException() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ConnectContext.threadLocalInfo.set(ctx);
        StatementBase stmt = SqlParser.parseSingleStatement("CREATE TABLE t0(k1 INT)", SqlModeHelper.MODE_DEFAULT);
        StmtExecutor executor = new StmtExecutor(ctx, stmt);

        new MockUp<DDLStmtExecutor>() {
            @Mock
            public ShowResultSet execute(StatementBase ignoredStmt, ConnectContext ignoredCtx) throws Exception {
                throw new QueryStateException(MysqlStateType.ERR, "mock ddl failure");
            }
        };

        Deencapsulation.invoke(executor, "handleDdlStmt");
    }

    @Test
    public void testEmbedExplainPlanInProfileScenarios() throws Exception {
        new MockUp<WarehouseManager>() {
            @Mock
            public String getWarehouseComputeResourceName(ComputeResource computeResource) {
                return "default_warehouse";
            }
        };

        FeConstants.runningUnitTest = true;
        UtFrameUtils.createMinStarRocksCluster();
        ConnectContext setupCtx = UtFrameUtils.createDefaultCtx();
        StarRocksAssert starRocksAssert = new StarRocksAssert(setupCtx);
        String dbName = "test_explain_in_profile_db";
        starRocksAssert.withDatabase(dbName).useDatabase(dbName);
        starRocksAssert.withTable("CREATE TABLE `embed_explain_t` (\n" +
                "  `k1` int NULL,\n" +
                "  `k2` int NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`k1`)\n" +
                "DISTRIBUTED BY HASH(`k1`) BUCKETS 3\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\"\n" +
                ");");

        String querySql = "SELECT k1, k2 FROM embed_explain_t WHERE k2 = 12345";

        // Case 1: Flag off -> Summary must NOT carry ExplainPlan info-string.
        ConnectContext offCtx = UtFrameUtils.createDefaultCtx();
        offCtx.setDatabase(dbName);
        ConnectContext.threadLocalInfo.set(offCtx);
        offCtx.getSessionVariable().setEnableProfile(true);
        offCtx.getSessionVariable().setEnableExplainInProfile(false);
        ExecPlan offPlan = UtFrameUtils.getPlanAndFragment(offCtx, querySql).second;
        StatementBase offStmt = SqlParser.parseSingleStatement(querySql, SqlModeHelper.MODE_DEFAULT);
        StmtExecutor offExecutor = new StmtExecutor(offCtx, offStmt);
        RuntimeProfile offProfile = Deencapsulation.invoke(offExecutor, "buildTopLevelProfile");
        Deencapsulation.invoke(offExecutor, "maybeEmbedExplainPlanInProfile", offProfile, offPlan);
        RuntimeProfile offSummary = offProfile.getChild("Summary");
        Assertions.assertNotNull(offSummary);
        Assertions.assertNull(offSummary.getInfoString(ProfileKeyDictionary.EXPLAIN_PLAN),
                "ExplainPlan must be absent when enable_explain_in_profile is false");

        // Case 2: Flag on -> Summary should carry ExplainPlan info-string with COSTS-level content
        // produced by the real optimizer (not a synthetic plan).
        ConnectContext onCtx = UtFrameUtils.createDefaultCtx();
        onCtx.setDatabase(dbName);
        ConnectContext.threadLocalInfo.set(onCtx);
        onCtx.getSessionVariable().setEnableProfile(true);
        onCtx.getSessionVariable().setEnableExplainInProfile(true);
        ExecPlan onPlan = UtFrameUtils.getPlanAndFragment(onCtx, querySql).second;
        StatementBase onStmt = SqlParser.parseSingleStatement(querySql, SqlModeHelper.MODE_DEFAULT);
        StmtExecutor onExecutor = new StmtExecutor(onCtx, onStmt);
        RuntimeProfile onProfile = Deencapsulation.invoke(onExecutor, "buildTopLevelProfile");
        Deencapsulation.invoke(onExecutor, "maybeEmbedExplainPlanInProfile", onProfile, onPlan);
        RuntimeProfile onSummary = onProfile.getChild("Summary");
        Assertions.assertNotNull(onSummary);
        String embedded = onSummary.getInfoString(ProfileKeyDictionary.EXPLAIN_PLAN);
        Assertions.assertNotNull(embedded,
                "ExplainPlan must be embedded when enable_explain_in_profile is true");
        Assertions.assertFalse(onCtx.isExplainForProfile(), "Embedding must reset explainForProfile after rendering");
        Assertions.assertTrue(embedded.contains("PLAN FRAGMENT"),
                "Embedded explain plan should contain rendered fragment headers");
        Assertions.assertTrue(embedded.contains("OlapScanNode"),
                "Embedded explain plan should describe the OLAP scan against the test table");
        Assertions.assertTrue(embedded.contains("embed_explain_t"),
                "Embedded explain plan should reference the table being scanned");
        // COSTS-level output renders cardinality/column-statistics that NORMAL/VERBOSE-only paths skip.
        Assertions.assertTrue(embedded.contains("cardinality:"),
                "Embedded explain plan should render COSTS-level content (cardinality)");
        // Sanity-check the literal predicate is rendered (not digested) when desensitization is off.
        Assertions.assertTrue(embedded.contains("= 12345"),
                "Embedded explain plan should render predicate literals as-is when desensitization is off");

        // Case 3: Flag on + Config.enable_sql_desensitize_in_log -> embedded plan must digest predicate
        // literals via the EnableDigest path, even though the session-local enable_desensitize_explain
        // signal starts off. The helper must also restore the session signal afterward.
        boolean prevConfigDesensitize = Config.enable_sql_desensitize_in_log;
        Config.enable_sql_desensitize_in_log = true;
        try {
            ConnectContext desensitizeCtx = UtFrameUtils.createDefaultCtx();
            desensitizeCtx.setDatabase(dbName);
            ConnectContext.threadLocalInfo.set(desensitizeCtx);
            desensitizeCtx.getSessionVariable().setEnableProfile(true);
            desensitizeCtx.getSessionVariable().setEnableExplainInProfile(true);
            desensitizeCtx.getSessionVariable().setEnableDesensitizeExplain(false);
            ExecPlan desensitizePlan = UtFrameUtils.getPlanAndFragment(desensitizeCtx, querySql).second;
            StatementBase desensitizeStmt = SqlParser.parseSingleStatement(querySql, SqlModeHelper.MODE_DEFAULT);
            StmtExecutor desensitizeExecutor = new StmtExecutor(desensitizeCtx, desensitizeStmt);
            RuntimeProfile desensitizeProfile = Deencapsulation.invoke(desensitizeExecutor, "buildTopLevelProfile");
            Deencapsulation.invoke(desensitizeExecutor, "maybeEmbedExplainPlanInProfile",
                    desensitizeProfile, desensitizePlan);
            String desensitizedEmbedded =
                    desensitizeProfile.getChild("Summary").getInfoString(ProfileKeyDictionary.EXPLAIN_PLAN);
            Assertions.assertNotNull(desensitizedEmbedded);
            // The predicate literal must be digested via the explainExpr path, not rendered as 12345.
            Assertions.assertFalse(desensitizedEmbedded.contains("= 12345"),
                    "Predicate literals must be digested when desensitization is enabled");
            Assertions.assertTrue(desensitizedEmbedded.contains("= ?"),
                    "Predicate literals must be rendered as a digest marker when desensitization is enabled");
            // The helper must restore the previous value of enable_desensitize_explain so that
            // subsequent code in the session does not see a leaked override.
            Assertions.assertFalse(desensitizeCtx.getSessionVariable().isEnableDesensitizeExplain(),
                    "Embedding must restore enable_desensitize_explain after rendering");
        } finally {
            Config.enable_sql_desensitize_in_log = prevConfigDesensitize;
        }
    }

    @Test
    public void testExecTimeout() {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ConnectContext.threadLocalInfo.set(ctx);

        {
            StatementBase stmt = SqlParser.parseSingleStatement("select * from t1", SqlModeHelper.MODE_DEFAULT);
            StmtExecutor executor = new StmtExecutor(new ConnectContext(), stmt);
            Assertions.assertEquals(ctx.getSessionVariable().getQueryTimeoutS(), executor.getExecTimeout());
        }
        {
            StatementBase stmt = SqlParser.parseSingleStatement("analyze table t1", SqlModeHelper.MODE_DEFAULT);
            StmtExecutor executor = new StmtExecutor(new ConnectContext(), stmt);
            Assertions.assertEquals(Config.statistic_collect_query_timeout, executor.getExecTimeout());
        }
        {
            StatementBase stmt = SqlParser.parseSingleStatement("create table t2 as select * from t1",
                    SqlModeHelper.MODE_DEFAULT);
            StmtExecutor executor = new StmtExecutor(new ConnectContext(), stmt);
            Assertions.assertEquals(ctx.getSessionVariable().getInsertTimeoutS(), executor.getExecTimeout());
        }
    }

    @Test
    public void testExecTimeoutWithTableQueryTimeout() throws Exception {
        FeConstants.runningUnitTest = true;
        UtFrameUtils.createMinStarRocksCluster();
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        StarRocksAssert starRocksAssert = new StarRocksAssert(ctx);

        // Create test database
        String dbName = "test_table_timeout_db";
        starRocksAssert.withDatabase(dbName).useDatabase(dbName);

        // Create table without table_query_timeout
        String createTableStmt1 = "CREATE TABLE `t1` (\n" +
                "  `k1` int NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`k1`)\n" +
                "DISTRIBUTED BY HASH(`k1`) BUCKETS 3\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\"\n" +
                ");";
        starRocksAssert.withTable(createTableStmt1);

        // Create table with table_query_timeout = 120
        String createTableStmt2 = "CREATE TABLE `t2` (\n" +
                "  `k1` int NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`k1`)\n" +
                "DISTRIBUTED BY HASH(`k1`) BUCKETS 3\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"table_query_timeout\" = \"120\"\n" +
                ");";
        starRocksAssert.withTable(createTableStmt2);

        // Create table with table_query_timeout = 600 (greater than cluster timeout 300)
        String createTableStmt3 = "CREATE TABLE `t3` (\n" +
                "  `k1` int NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`k1`)\n" +
                "DISTRIBUTED BY HASH(`k1`) BUCKETS 3\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"table_query_timeout\" = \"600\"\n" +
                ");";
        starRocksAssert.withTable(createTableStmt3);

        // Create table with table_query_timeout = 60
        String createTableStmt4 = "CREATE TABLE `t4` (\n" +
                "  `k1` int NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`k1`)\n" +
                "DISTRIBUTED BY HASH(`k1`) BUCKETS 3\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"table_query_timeout\" = \"60\"\n" +
                ");";
        starRocksAssert.withTable(createTableStmt4);

        // Test 1: User not explicitly set session timeout, table has no table_query_timeout
        // Should use cluster timeout (default 300)
        {
            ConnectContext testCtx = UtFrameUtils.createDefaultCtx();
            testCtx.setDatabase(dbName);
            StatementBase stmt = SqlParser.parseSingleStatement("select * from t1", SqlModeHelper.MODE_DEFAULT);
            StmtExecutor executor = new StmtExecutor(testCtx, stmt);
            int defaultTimeout = testCtx.getSessionVariable().getQueryTimeoutS();
            Assertions.assertEquals(defaultTimeout, executor.getExecTimeout());
        }

        // Test 2: User not explicitly set session timeout, table has table_query_timeout = 120
        // Should use table_query_timeout (120)
        {
            ConnectContext testCtx = UtFrameUtils.createDefaultCtx();
            testCtx.setDatabase(dbName);
            StatementBase stmt = SqlParser.parseSingleStatement("select * from t2", SqlModeHelper.MODE_DEFAULT);
            Analyzer.analyze(stmt, testCtx); // Analyze SQL to resolve table references
            StmtExecutor executor = new StmtExecutor(testCtx, stmt);
            Assertions.assertEquals(120, executor.getExecTimeout());
            // Verify table timeout info
            Assertions.assertNotNull(executor.getTableQueryTimeoutInfo());
            Assertions.assertEquals("test_table_timeout_db.t2", executor.getTableQueryTimeoutInfo().first);
            Assertions.assertEquals(120, executor.getTableQueryTimeoutInfo().second.intValue());
        }

        // Test 3: User not explicitly set session timeout, table has table_query_timeout = 600 (greater than cluster timeout)
        // Should use table_query_timeout (600) - this is the new behavior
        {
            ConnectContext testCtx = UtFrameUtils.createDefaultCtx();
            testCtx.setDatabase(dbName);
            StatementBase stmt = SqlParser.parseSingleStatement("select * from t3", SqlModeHelper.MODE_DEFAULT);
            Analyzer.analyze(stmt, testCtx); // Analyze SQL to resolve table references
            StmtExecutor executor = new StmtExecutor(testCtx, stmt);
            Assertions.assertEquals(600, executor.getExecTimeout());
            // Verify table timeout info
            Assertions.assertNotNull(executor.getTableQueryTimeoutInfo());
            Assertions.assertEquals("test_table_timeout_db.t3", executor.getTableQueryTimeoutInfo().first);
            Assertions.assertEquals(600, executor.getTableQueryTimeoutInfo().second.intValue());
        }

        // Test 4: User explicitly set session timeout = 200, table has table_query_timeout = 120
        // Should use session timeout (200) - session timeout has higher priority
        {
            ConnectContext testCtx = UtFrameUtils.createDefaultCtx();
            testCtx.setDatabase(dbName);
            testCtx.getSessionVariable().setQueryTimeoutS(200);
            StatementBase stmt = SqlParser.parseSingleStatement("select * from t2", SqlModeHelper.MODE_DEFAULT);
            Analyzer.analyze(stmt, testCtx); // Analyze SQL to resolve table references
            StmtExecutor executor = new StmtExecutor(testCtx, stmt);
            Assertions.assertEquals(200, executor.getExecTimeout());
        }

        // Test 5: User explicitly set session timeout = 100, table has table_query_timeout = 600
        // Should use session timeout (100) - session timeout has higher priority
        {
            ConnectContext testCtx = UtFrameUtils.createDefaultCtx();
            testCtx.setDatabase(dbName);
            testCtx.getSessionVariable().setQueryTimeoutS(100);
            StatementBase stmt = SqlParser.parseSingleStatement("select * from t3", SqlModeHelper.MODE_DEFAULT);
            Analyzer.analyze(stmt, testCtx); // Analyze SQL to resolve table references
            StmtExecutor executor = new StmtExecutor(testCtx, stmt);
            Assertions.assertEquals(100, executor.getExecTimeout());
        }

        // Test 6: Multiple tables with different table_query_timeout, should use minimum
        // t2 has 120, t4 has 60, should use 60
        {
            ConnectContext testCtx = UtFrameUtils.createDefaultCtx();
            testCtx.setDatabase(dbName);
            StatementBase stmt = SqlParser.parseSingleStatement("select * from t2, t4", SqlModeHelper.MODE_DEFAULT);
            Analyzer.analyze(stmt, testCtx); // Analyze SQL to resolve table references
            StmtExecutor executor = new StmtExecutor(testCtx, stmt);
            Assertions.assertEquals(60, executor.getExecTimeout());
            // Verify table timeout info points to the table with minimum timeout
            Assertions.assertNotNull(executor.getTableQueryTimeoutInfo());
            Assertions.assertEquals(60, executor.getTableQueryTimeoutInfo().second.intValue());
        }

        // Test 7: Test getTableQueryTimeoutInfo when no table timeout is set
        {
            ConnectContext testCtx = UtFrameUtils.createDefaultCtx();
            testCtx.setDatabase(dbName);
            StatementBase stmt = SqlParser.parseSingleStatement("select * from t1", SqlModeHelper.MODE_DEFAULT);
            Analyzer.analyze(stmt, testCtx); // Analyze SQL to resolve table references
            StmtExecutor executor = new StmtExecutor(testCtx, stmt);
            executor.getExecTimeout(); // Initialize timeout
            Assertions.assertNull(executor.getTableQueryTimeoutInfo());
        }

        // Test 8: Test getTableQueryTimeoutInfo when table timeout is set
        {
            ConnectContext testCtx = UtFrameUtils.createDefaultCtx();
            testCtx.setDatabase(dbName);
            StatementBase stmt = SqlParser.parseSingleStatement("select * from t2", SqlModeHelper.MODE_DEFAULT);
            Analyzer.analyze(stmt, testCtx); // Analyze SQL to resolve table references
            StmtExecutor executor = new StmtExecutor(testCtx, stmt);
            executor.getExecTimeout(); // Initialize timeout
            Pair<String, Integer> timeoutInfo = executor.getTableQueryTimeoutInfo();
            Assertions.assertNotNull(timeoutInfo);
            Assertions.assertEquals("test_table_timeout_db.t2", timeoutInfo.first);
            Assertions.assertEquals(120, timeoutInfo.second.intValue());
        }

        // Test 9: Test with non-QueryStatement (should use session timeout)
        {
            ConnectContext testCtx = UtFrameUtils.createDefaultCtx();
            testCtx.setDatabase(dbName);
            // Use a non-query statement like SHOW
            StatementBase stmt = SqlParser.parseSingleStatement("SHOW TABLES", SqlModeHelper.MODE_DEFAULT);
            StmtExecutor executor = new StmtExecutor(testCtx, stmt);
            int timeout = executor.getExecTimeout();
            int defaultTimeout = testCtx.getSessionVariable().getQueryTimeoutS();
            Assertions.assertEquals(defaultTimeout, timeout);
            Assertions.assertNull(executor.getTableQueryTimeoutInfo());
        }

        // Test 10: Test getTableQueryTimeoutInfo coverage (lines 685, 687, 688)
        // This test ensures both return paths of getTableQueryTimeoutInfo are covered
        {
            ConnectContext testCtx = UtFrameUtils.createDefaultCtx();
            testCtx.setDatabase(dbName);
            
            // Test with table timeout set
            StatementBase stmt1 = SqlParser.parseSingleStatement("select * from t2", SqlModeHelper.MODE_DEFAULT);
            Analyzer.analyze(stmt1, testCtx); // Analyze SQL to resolve table references
            StmtExecutor executor1 = new StmtExecutor(testCtx, stmt1);
            executor1.getExecTimeout();
            Pair<String, Integer> info1 = executor1.getTableQueryTimeoutInfo();
            Assertions.assertNotNull(info1);
            Assertions.assertEquals("test_table_timeout_db.t2", info1.first);
            Assertions.assertEquals(120, info1.second.intValue());
            
            // Test without table timeout
            StatementBase stmt2 = SqlParser.parseSingleStatement("select * from t1", SqlModeHelper.MODE_DEFAULT);
            Analyzer.analyze(stmt2, testCtx); // Analyze SQL to resolve table references
            StmtExecutor executor2 = new StmtExecutor(testCtx, stmt2);
            executor2.getExecTimeout();
            Assertions.assertNull(executor2.getTableQueryTimeoutInfo());
        }

        // Test 11: Test exception handling when collectAllTable throws exception
        {
            ConnectContext testCtx = UtFrameUtils.createDefaultCtx();
            testCtx.setDatabase(dbName);
            StatementBase stmt = SqlParser.parseSingleStatement("select * from t2", SqlModeHelper.MODE_DEFAULT);
            Analyzer.analyze(stmt, testCtx); // Analyze SQL to resolve table references
            
            // Use a local scope to ensure the mock is cleaned up after the test
            {
                new MockUp<AnalyzerUtils>() {
                    @Mock
                    public java.util.Map<com.starrocks.catalog.TableName, com.starrocks.catalog.Table> collectAllTable(
                            StatementBase statementBase) {
                        throw new RuntimeException("Mock exception for testing");
                    }
                };
                
                StmtExecutor executor = new StmtExecutor(testCtx, stmt);
                // Should fall back to session timeout when exception occurs
                int timeout = executor.getExecTimeout();
                int defaultTimeout = testCtx.getSessionVariable().getQueryTimeoutS();
                Assertions.assertEquals(defaultTimeout, timeout);
                Assertions.assertNull(executor.getTableQueryTimeoutInfo());
            }
            // Mock is automatically cleaned up when it goes out of scope
        }

        // Test 12: Test that isSessionQueryTimeoutOverridden() exception propagates to getExecTimeout()
        {
            ConnectContext testCtx = UtFrameUtils.createDefaultCtx();
            testCtx.setDatabase(dbName);
            // Ensure ConnectContext.get() is not null for getExecTimeout()
            ConnectContext.set(testCtx);

            // Use a table without table_query_timeout so the result is deterministic (falls back to session timeout).
            StatementBase stmt = SqlParser.parseSingleStatement("select * from t1", SqlModeHelper.MODE_DEFAULT);
            Analyzer.analyze(stmt, testCtx);

            // Mock isSessionQueryTimeoutOverridden() to throw, so getExecTimeout() should also throw
            new MockUp<ConnectContext>() {
                @Mock
                public boolean isSessionQueryTimeoutOverridden() {
                    throw new RuntimeException("Mock exception for isSessionQueryTimeoutOverridden()");
                }
            };

            try {
                StmtExecutor executor = new StmtExecutor(testCtx, stmt);
                // Since isSessionQueryTimeoutOverridden() throws, getExecTimeout() should also throw
                Assertions.assertThrows(RuntimeException.class, () -> executor.getExecTimeout());
            } finally {
                ConnectContext.remove();
            }
        }
    }

    @Test
    public void testTransactionStmtWithSqlTransactionDisabled() throws Exception {
        FeConstants.runningUnitTest = true;
        UtFrameUtils.createMinStarRocksCluster();

        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ctx.setThreadLocalInfo();
        ctx.setQueryId(UUIDUtil.genUUID());
        ctx.setExecutionId(new TUniqueId(1, 2));

        // Disable SQL transaction
        ctx.getSessionVariable().setEnableSqlTransaction(false);

        // Test 1: BEGIN statement when transaction is disabled - should return OK
        {
            StatementBase stmt = SqlParser.parseSingleStatement("BEGIN", SqlModeHelper.MODE_DEFAULT);
            Assertions.assertTrue(stmt instanceof BeginStmt);
            StmtExecutor executor = new StmtExecutor(ctx, stmt);
            executor.execute();

            Assertions.assertFalse(ctx.getState().isError());
            Assertions.assertEquals(MysqlStateType.OK, ctx.getState().getStateType());
        }

        // Test 2: COMMIT statement when transaction is disabled and txnId is 0 - should return OK
        {
            ctx.setTxnId(0);
            ctx.setQueryId(UUIDUtil.genUUID());
            StatementBase stmt = SqlParser.parseSingleStatement("COMMIT", SqlModeHelper.MODE_DEFAULT);
            Assertions.assertTrue(stmt instanceof CommitStmt);
            StmtExecutor executor = new StmtExecutor(ctx, stmt);
            executor.execute();

            Assertions.assertFalse(ctx.getState().isError());
            Assertions.assertEquals(MysqlStateType.OK, ctx.getState().getStateType());
        }

        // Test 3: ROLLBACK statement when transaction is disabled and txnId is 0 - should return OK
        {
            ctx.setTxnId(0);
            ctx.setQueryId(UUIDUtil.genUUID());
            StatementBase stmt = SqlParser.parseSingleStatement("ROLLBACK", SqlModeHelper.MODE_DEFAULT);
            Assertions.assertTrue(stmt instanceof RollbackStmt);
            StmtExecutor executor = new StmtExecutor(ctx, stmt);
            executor.execute();

            Assertions.assertFalse(ctx.getState().isError());
            Assertions.assertEquals(MysqlStateType.OK, ctx.getState().getStateType());
        }
    }

    @Test
    public void testTransactionStmtWithSqlTransactionEnabled() throws Exception {
        FeConstants.runningUnitTest = true;
        UtFrameUtils.createMinStarRocksCluster();

        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ctx.setThreadLocalInfo();
        ctx.setQueryId(UUIDUtil.genUUID());
        ctx.setExecutionId(new TUniqueId(3, 4));

        // Enable SQL transaction (default is true)
        ctx.getSessionVariable().setEnableSqlTransaction(true);

        // Test 1: BEGIN statement when transaction is enabled
        {
            StatementBase stmt = SqlParser.parseSingleStatement("BEGIN", SqlModeHelper.MODE_DEFAULT);
            Assertions.assertTrue(stmt instanceof BeginStmt);
            StmtExecutor executor = new StmtExecutor(ctx, stmt);
            executor.execute();

            // Should not be error state
            Assertions.assertFalse(ctx.getState().isError());
            // Verify txnId is set
            Assertions.assertNotEquals(0, ctx.getTxnId());

            // Cleanup
            long txnId = ctx.getTxnId();
            GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().clearExplicitTxnState(txnId);
            ctx.setTxnId(0);
        }

        // Test 2: COMMIT statement when transaction is enabled
        {
            // First begin a transaction
            ctx.setQueryId(UUIDUtil.genUUID());
            ctx.setExecutionId(new TUniqueId(5, 6));
            StatementBase beginStmt = SqlParser.parseSingleStatement("BEGIN", SqlModeHelper.MODE_DEFAULT);
            StmtExecutor beginExecutor = new StmtExecutor(ctx, beginStmt);
            beginExecutor.execute();
            long txnId = ctx.getTxnId();
            Assertions.assertNotEquals(0, txnId);

            // Then commit
            ctx.setQueryId(UUIDUtil.genUUID());
            ctx.setExecutionId(new TUniqueId(7, 8));
            StatementBase commitStmt = SqlParser.parseSingleStatement("COMMIT", SqlModeHelper.MODE_DEFAULT);
            StmtExecutor commitExecutor = new StmtExecutor(ctx, commitStmt);
            commitExecutor.execute();

            // Should not be error state
            Assertions.assertFalse(ctx.getState().isError());
            // TxnId should be cleared after commit
            Assertions.assertEquals(0, ctx.getTxnId());
        }

        // Test 3: ROLLBACK statement when transaction is enabled
        {
            // First begin a transaction
            ctx.setQueryId(UUIDUtil.genUUID());
            ctx.setExecutionId(new TUniqueId(9, 10));
            StatementBase beginStmt = SqlParser.parseSingleStatement("BEGIN", SqlModeHelper.MODE_DEFAULT);
            StmtExecutor beginExecutor = new StmtExecutor(ctx, beginStmt);
            beginExecutor.execute();
            long txnId = ctx.getTxnId();
            Assertions.assertNotEquals(0, txnId);

            // Then rollback
            ctx.setQueryId(UUIDUtil.genUUID());
            ctx.setExecutionId(new TUniqueId(11, 12));
            StatementBase rollbackStmt = SqlParser.parseSingleStatement("ROLLBACK", SqlModeHelper.MODE_DEFAULT);
            StmtExecutor rollbackExecutor = new StmtExecutor(ctx, rollbackStmt);
            rollbackExecutor.execute();

            // Should not be error state
            Assertions.assertFalse(ctx.getState().isError());
            // TxnId should be cleared after rollback
            Assertions.assertEquals(0, ctx.getTxnId());
        }
    }

    @Test
    public void testCommitRollbackWithTxnIdWhenTransactionDisabled() throws Exception {
        FeConstants.runningUnitTest = true;
        UtFrameUtils.createMinStarRocksCluster();

        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ctx.setThreadLocalInfo();

        // First enable transaction and begin
        ctx.getSessionVariable().setEnableSqlTransaction(true);
        ctx.setQueryId(UUIDUtil.genUUID());
        ctx.setExecutionId(new TUniqueId(13, 14));
        StatementBase beginStmt = SqlParser.parseSingleStatement("BEGIN", SqlModeHelper.MODE_DEFAULT);
        StmtExecutor beginExecutor = new StmtExecutor(ctx, beginStmt);
        beginExecutor.execute();
        long txnId = ctx.getTxnId();
        Assertions.assertNotEquals(0, txnId);

        // Now disable transaction but txnId is still set
        ctx.getSessionVariable().setEnableSqlTransaction(false);

        // COMMIT should still work because txnId != 0
        ctx.setQueryId(UUIDUtil.genUUID());
        ctx.setExecutionId(new TUniqueId(15, 16));
        StatementBase commitStmt = SqlParser.parseSingleStatement("COMMIT", SqlModeHelper.MODE_DEFAULT);
        StmtExecutor commitExecutor = new StmtExecutor(ctx, commitStmt);
        commitExecutor.execute();

        // Should not be error state
        Assertions.assertFalse(ctx.getState().isError());
        // TxnId should be cleared after commit
        Assertions.assertEquals(0, ctx.getTxnId());
    }

    @Test
    public void testAddRunningQueryDetailRestoresComputeResource() throws Exception {
        FeConstants.runningUnitTest = true;
        UtFrameUtils.createMinStarRocksCluster();

        new MockUp<RunMode>() {
            @Mock
            boolean isSharedDataMode() {
                return true;
            }
        };
        new MockUp<ConnectContext>() {
            @Mock
            public void applyWarehouseSessionVariable(String warehouse, SessionVariable sv) {
                sv.setWarehouseName(warehouse);
            }
        };

        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ctx.setThreadLocalInfo();

        String originalWarehouse = ctx.getCurrentWarehouseName();
        ComputeResource originalResource = WarehouseComputeResource.of(WarehouseManager.DEFAULT_WAREHOUSE_ID);
        ctx.setCurrentComputeResource(originalResource);

        String hintedWarehouse = "query_detail_hint_warehouse";
        String sql = "select /*+ SET_VAR(warehouse='" + hintedWarehouse + "') */ 1";
        ctx.setQueryId(UUIDUtil.genUUID());
        ctx.setExecutionId(UUIDUtil.toTUniqueId(ctx.getQueryId()));
        StatementBase stmt = SqlParser.parseSingleStatement(sql, SqlModeHelper.MODE_DEFAULT);
        stmt.setOrigStmt(new com.starrocks.sql.ast.OriginStatement(sql, 0));
        StmtExecutor executor = new StmtExecutor(ctx, stmt);

        // Enable query detail collection
        boolean oldConfig = Config.enable_collect_query_detail_info;
        Config.enable_collect_query_detail_info = true;
        try {
            executor.addRunningQueryDetail(stmt);
        } finally {
            Config.enable_collect_query_detail_info = oldConfig;
        }

        QueryDetail queryDetail = ctx.getQueryDetail();
        Assertions.assertNotNull(queryDetail);
        Assertions.assertEquals(hintedWarehouse, queryDetail.getWarehouse());
        Assertions.assertEquals(originalWarehouse, ctx.getCurrentWarehouseName());

        ComputeResource afterResource = ctx.getCurrentComputeResourceNoAcquire();
        Assertions.assertEquals(originalResource, afterResource,
                "ComputeResource should be restored after addRunningQueryDetail");
    }

    @Test
    public void testRollbackWithTxnIdWhenTransactionDisabled() throws Exception {
        FeConstants.runningUnitTest = true;
        UtFrameUtils.createMinStarRocksCluster();

        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ctx.setThreadLocalInfo();

        // First enable transaction and begin
        ctx.getSessionVariable().setEnableSqlTransaction(true);
        ctx.setQueryId(UUIDUtil.genUUID());
        ctx.setExecutionId(new TUniqueId(17, 18));
        StatementBase beginStmt = SqlParser.parseSingleStatement("BEGIN", SqlModeHelper.MODE_DEFAULT);
        StmtExecutor beginExecutor = new StmtExecutor(ctx, beginStmt);
        beginExecutor.execute();
        long txnId = ctx.getTxnId();
        Assertions.assertNotEquals(0, txnId);

        // Now disable transaction but txnId is still set
        ctx.getSessionVariable().setEnableSqlTransaction(false);

        // ROLLBACK should still work because txnId != 0
        ctx.setQueryId(UUIDUtil.genUUID());
        ctx.setExecutionId(new TUniqueId(19, 20));
        StatementBase rollbackStmt = SqlParser.parseSingleStatement("ROLLBACK", SqlModeHelper.MODE_DEFAULT);
        StmtExecutor rollbackExecutor = new StmtExecutor(ctx, rollbackStmt);
        rollbackExecutor.execute();

        // Should not be error state
        Assertions.assertFalse(ctx.getState().isError());
        // TxnId should be cleared after rollback
        Assertions.assertEquals(0, ctx.getTxnId());
    }

    @Test
    public void testAuditStatisticsRefreshesCoordinatorSnapshots(@Mocked Coordinator coordinator) {
        StmtExecutor executor = new StmtExecutor(new ConnectContext(), new ShowFrontendsStmt());
        Assertions.assertEquals(0L, executor.getQueryStatisticsForAuditLog().scanRows);
        PQueryStatistics first = new PQueryStatistics();
        first.scanRows = 1L;
        PQueryStatistics second = new PQueryStatistics();
        second.scanRows = 2L;
        new Expectations() {
            {
                coordinator.getAuditStatistics();
                returns(first, second);
                minTimes = 0;
            }
        };
        Deencapsulation.setField(executor, "coord", coordinator);
        Assertions.assertEquals(1L, executor.getQueryStatisticsForAuditLog().scanRows);
        Assertions.assertEquals(2L, executor.getQueryStatisticsForAuditLog().scanRows);
        Assertions.assertEquals(1L, first.scanRows);
    }

    @Test
    public void testAuditStatisticsPrefersAuthoritativeResults(@Mocked Coordinator coordinator) {
        PQueryStatistics partial = new PQueryStatistics();
        partial.scanRows = 1L;
        new Expectations() {
            {
                coordinator.getAuditStatistics();
                result = partial;
                minTimes = 0;
            }
        };
        StatementBase stmt = SqlParser.parseSingleStatement("select 1", SqlModeHelper.MODE_DEFAULT);
        stmt.setOrigStmt(new OriginStatement("select 1", 0));
        StmtExecutor executor = new StmtExecutor(new ConnectContext(), stmt);
        Deencapsulation.setField(executor, "coord", coordinator);
        Assertions.assertEquals(1L, executor.getQueryStatisticsForAuditLog().scanRows);

        PQueryStatistics forwarded = new PQueryStatistics();
        forwarded.scanRows = 10L;
        executor.setQueryStatistics(forwarded);
        Assertions.assertSame(forwarded, executor.getQueryStatisticsForAuditLog());
        PQueryStatistics batchStatistics = new PQueryStatistics();
        batchStatistics.scanRows = 20L;
        RowBatch batch = new RowBatch();
        batch.setQueryStatistics(batchStatistics);
        executor.processQueryStatisticsFromResult(batch, null, false);
        Assertions.assertSame(batchStatistics, executor.getQueryStatisticsForAuditLog());
    }

    @Test
    public void testFailedQueryDetailUsesCoordinatorStatistics() {
        boolean oldCollect = Config.enable_collect_query_detail_info;
        Config.enable_collect_query_detail_info = true;
        try {
            ConnectContext ctx = UtFrameUtils.createDefaultCtx();
            ConnectContext.threadLocalInfo.set(ctx);
            StatementBase stmt = SqlParser.parseSingleStatement("select 1", SqlModeHelper.MODE_DEFAULT);
            UUID queryId = UUIDUtil.genUUID();
            ctx.setQueryId(queryId);
            StmtExecutor executor = new StmtExecutor(ctx, stmt);

            executor.addRunningQueryDetail(stmt);

            // Force placeholder stats by calling the getter before coordinator stats are available.
            executor.getQueryStatisticsForAuditLog();

            PQueryStatistics coordinatorStats = new PQueryStatistics();
            coordinatorStats.scanBytes = 123L;
            coordinatorStats.scanRows = 456L;
            coordinatorStats.cpuCostNs = 789L;
            coordinatorStats.memCostBytes = 321L;

            Coordinator coordinator = new Coordinator() {
                @Override
                public void startScheduling(ScheduleOption option) {
                }

                @Override
                public String getSchedulerExplain() {
                    return "";
                }

                @Override
                public void updateFragmentExecStatus(com.starrocks.thrift.TReportExecStatusParams params) {
                }

                @Override
                public void updateAuditStatistics(com.starrocks.thrift.TReportAuditStatisticsParams params) {
                }

                @Override
                public void cancel(com.starrocks.proto.PPlanFragmentCancelReason reason, String message) {
                }

                @Override
                public void onFinished() {
                }

                @Override
                public com.starrocks.qe.scheduler.slot.LogicalSlot getSlot() {
                    return null;
                }

                @Override
                public RowBatch getNext() {
                    return null;
                }

                @Override
                public boolean join(int timeoutSecond) {
                    return false;
                }

                @Override
                public boolean checkBackendState() {
                    return false;
                }

                @Override
                public boolean isThriftServerHighLoad() {
                    return false;
                }

                @Override
                public void setLoadJobType(com.starrocks.thrift.TLoadJobType type) {
                }

                @Override
                public com.starrocks.thrift.TLoadJobType getLoadJobType() {
                    return null;
                }

                @Override
                public long getLoadJobId() {
                    return 0;
                }

                @Override
                public void setLoadJobId(Long jobId) {
                }

                @Override
                public java.util.Map<Integer, com.starrocks.thrift.TNetworkAddress> getChannelIdToBEHTTPMap() {
                    return null;
                }

                @Override
                public java.util.Map<Integer, com.starrocks.thrift.TNetworkAddress> getChannelIdToBEPortMap() {
                    return null;
                }

                @Override
                public boolean isEnableLoadProfile() {
                    return false;
                }

                @Override
                public void clearExportStatus() {
                }

                @Override
                public void collectProfileSync() {
                }

                @Override
                public boolean tryProcessProfileAsync(java.util.function.Consumer<Boolean> task) {
                    return false;
                }

                @Override
                public void setTopProfileSupplier(
                        java.util.function.Supplier<com.starrocks.common.util.RuntimeProfile> topProfileSupplier) {
                }

                @Override
                public void setExecPlan(com.starrocks.sql.plan.ExecPlan execPlan) {
                }

                @Override
                public com.starrocks.common.util.RuntimeProfile buildQueryProfile(boolean needMerge) {
                    return null;
                }

                @Override
                public com.starrocks.common.util.RuntimeProfile getQueryProfile() {
                    return null;
                }

                @Override
                public java.util.List<String> getDeltaUrls() {
                    return null;
                }

                @Override
                public java.util.Map<String, String> getLoadCounters() {
                    return null;
                }

                @Override
                public java.util.List<com.starrocks.thrift.TTabletFailInfo> getFailInfos() {
                    return null;
                }

                @Override
                public java.util.List<com.starrocks.thrift.TTabletCommitInfo> getCommitInfos() {
                    return null;
                }

                @Override
                public java.util.List<com.starrocks.thrift.TSinkCommitInfo> getSinkCommitInfos() {
                    return null;
                }

                @Override
                public java.util.List<String> getExportFiles() {
                    return null;
                }

                @Override
                public String getTrackingUrl() {
                    return null;
                }

                @Override
                public java.util.List<String> getRejectedRecordPaths() {
                    return null;
                }

                @Override
                public java.util.List<QueryStatisticsItem.FragmentInstanceInfo> getFragmentInstanceInfos() {
                    return null;
                }

                @Override
                public com.starrocks.datacache.DataCacheSelectMetrics getDataCacheSelectMetrics() {
                    return null;
                }

                @Override
                public PQueryStatistics getAuditStatistics() {
                    return coordinatorStats;
                }

                @Override
                public com.starrocks.common.Status getExecStatus() {
                    return null;
                }

                @Override
                public boolean isUsingBackend(Long backendID) {
                    return false;
                }

                @Override
                public boolean isDone() {
                    return false;
                }

                @Override
                public com.starrocks.thrift.TUniqueId getQueryId() {
                    return null;
                }

                @Override
                public void setQueryId(com.starrocks.thrift.TUniqueId queryId) {
                }

                @Override
                public java.util.List<com.starrocks.planner.ScanNode> getScanNodes() {
                    return null;
                }

                @Override
                public long getStartTimeMs() {
                    return 0;
                }

                @Override
                public void setTimeoutSecond(int timeoutSecond) {
                }

                @Override
                public boolean isProfileAlreadyReported() {
                    return false;
                }

                @Override
                public String getWarehouseName() {
                    return "";
                }

                @Override
                public long getCurrentWarehouseId() {
                    return 0;
                }

                @Override
                public String getResourceGroupName() {
                    return "";
                }

                @Override
                public boolean isShortCircuit() {
                    return false;
                }
            };

            Deencapsulation.setField(executor, "coord", coordinator);


            ctx.setExecutionId(com.starrocks.common.util.UUIDUtil.toTUniqueId(queryId));
            ctx.setCurrentThreadId(Thread.currentThread().getId());
            ctx.setCurrentThreadAllocatedMemory(0L);
            ctx.getState().setError("failed");
            ctx.getState().setErrType(QueryState.ErrType.INTERNAL_ERR);
            ctx.getQueryDetail().setState(QueryMemState.FAILED);
            executor.addFinishedQueryDetail();

            QueryDetail detail = ctx.getQueryDetail();
            Assertions.assertNotNull(detail);
            Assertions.assertEquals(QueryMemState.FAILED, detail.getState());
            Assertions.assertEquals(123L, detail.getScanBytes());
            Assertions.assertEquals(456L, detail.getScanRows());
            Assertions.assertEquals(789L, detail.getCpuCostNs());
            Assertions.assertEquals(321L, detail.getMemCostBytes());
        } catch (Exception e) {
            throw new RuntimeException(e);
        } finally {
            Config.enable_collect_query_detail_info = oldCollect;
        }
    }

    public void testToCatalogTypeMapping() {
        Assertions.assertEquals("default", StmtExecutor.toCatalogType(Table.TableType.OLAP));
        Assertions.assertEquals("default", StmtExecutor.toCatalogType(Table.TableType.CLOUD_NATIVE));
        Assertions.assertEquals("default", StmtExecutor.toCatalogType(Table.TableType.MATERIALIZED_VIEW));
        Assertions.assertEquals("default", StmtExecutor.toCatalogType(Table.TableType.CLOUD_NATIVE_MATERIALIZED_VIEW));
        Assertions.assertEquals("hive", StmtExecutor.toCatalogType(Table.TableType.HIVE));
        Assertions.assertEquals("hive", StmtExecutor.toCatalogType(Table.TableType.HIVE_VIEW));
        Assertions.assertEquals("iceberg", StmtExecutor.toCatalogType(Table.TableType.ICEBERG));
        Assertions.assertEquals("iceberg", StmtExecutor.toCatalogType(Table.TableType.ICEBERG_VIEW));
        Assertions.assertEquals("hudi", StmtExecutor.toCatalogType(Table.TableType.HUDI));
        Assertions.assertEquals("deltalake", StmtExecutor.toCatalogType(Table.TableType.DELTALAKE));
        Assertions.assertEquals("jdbc", StmtExecutor.toCatalogType(Table.TableType.JDBC));
        Assertions.assertEquals("paimon", StmtExecutor.toCatalogType(Table.TableType.PAIMON));
        Assertions.assertEquals("paimon", StmtExecutor.toCatalogType(Table.TableType.PAIMON_VIEW));
        Assertions.assertEquals("odps", StmtExecutor.toCatalogType(Table.TableType.ODPS));
        Assertions.assertEquals("kudu", StmtExecutor.toCatalogType(Table.TableType.KUDU));
        Assertions.assertEquals("elasticsearch", StmtExecutor.toCatalogType(Table.TableType.ELASTICSEARCH));
        Assertions.assertEquals("default", StmtExecutor.toCatalogType(Table.TableType.MYSQL));
    }

    @Test
    public void testExtractCatalogTypes(@Mocked ScanNode scanNode,
                                        @Mocked TupleDescriptor tupleDescriptor,
                                        @Mocked Table table) throws Exception {
        StatementBase stmt = SqlParser.parseSingleStatement("select 1", SqlModeHelper.MODE_DEFAULT);
        ConnectContext ctx = new ConnectContext();
        StmtExecutor executor = new StmtExecutor(ctx, stmt);

        java.lang.reflect.Method extractCatalogTypesMethod =
                StmtExecutor.class.getDeclaredMethod("extractCatalogTypes", ExecPlan.class);
        extractCatalogTypesMethod.setAccessible(true);

        @SuppressWarnings("unchecked")
        Set<String> nullPlanTypes = (Set<String>) extractCatalogTypesMethod.invoke(executor, new Object[] {null});
        Assertions.assertEquals(Collections.emptySet(), nullPlanTypes);

        ExecPlan emptyScanPlan = new ExecPlan();
        ctx.setCurrentCatalog(null);
        Set<String> nullCatalogTypes = Deencapsulation.invoke(executor, "extractCatalogTypes", emptyScanPlan);
        Assertions.assertEquals(Collections.singleton("default"), nullCatalogTypes);

        ctx.setCurrentCatalog("hive0");
        Set<String> externalCatalogTypes = Deencapsulation.invoke(executor, "extractCatalogTypes", emptyScanPlan);
        Assertions.assertEquals(Collections.singleton("default"), externalCatalogTypes);

        ExecPlan scanPlan = new ExecPlan();
        new Expectations(scanNode, tupleDescriptor, table) {
            {
                scanNode.getDesc();
                result = tupleDescriptor;
                tupleDescriptor.getTable();
                result = table;
                table.getType();
                result = Table.TableType.HUDI;
            }
        };
        scanPlan.getScanNodes().add(scanNode);
        Set<String> scanNodeTypes = Deencapsulation.invoke(executor, "extractCatalogTypes", scanPlan);
        Assertions.assertEquals(Sets.newHashSet("hudi"), scanNodeTypes);

        Deencapsulation.setField(executor, "catalogTypesInvolved", Sets.newHashSet("hive", "hudi"));
        Assertions.assertEquals(Sets.newHashSet("hive", "hudi"), executor.getCatalogTypesInvolved());
    }

    @Test
    public void testExecuteNonPrimaryKeyDeleteNormalReturnWithNotice() throws Exception {
        DeleteStmt stmt = new DeleteStmt(
                new TableRef(QualifiedName.of(Lists.newArrayList("db", "t")), null, NodePosition.ZERO),
                null,
                null);
        stmt.setOkInfoMessage("merge-on-read notice");

        DeleteMgr deleteMgr = new DeleteMgr();
        new MockUp<DeleteMgr>() {
            @Mock
            public void process(DeleteStmt s) {
                // Normal return without throwing (e.g. partition pruning yielded no work).
            }
        };

        QueryState state = StmtExecutor.executeNonPrimaryKeyDelete(stmt, deleteMgr, () -> "delete-stmt");

        Assertions.assertEquals(MysqlStateType.OK, state.getStateType());
        Assertions.assertEquals("merge-on-read notice", state.getInfoMessage());
    }

    @Test
    public void testExecuteNonPrimaryKeyDeleteNormalReturnWithoutNotice() throws Exception {
        DeleteStmt stmt = new DeleteStmt(
                new TableRef(QualifiedName.of(Lists.newArrayList("db", "t")), null, NodePosition.ZERO),
                null,
                null);
        // No setOkInfoMessage.

        DeleteMgr deleteMgr = new DeleteMgr();
        new MockUp<DeleteMgr>() {
            @Mock
            public void process(DeleteStmt s) {
                // Normal return.
            }
        };

        QueryState state = StmtExecutor.executeNonPrimaryKeyDelete(stmt, deleteMgr, () -> "delete-stmt");

        Assertions.assertEquals(MysqlStateType.OK, state.getStateType());
        Assertions.assertTrue(state.getInfoMessage() == null || state.getInfoMessage().isEmpty(),
                "no notice when okInfoMessage was not set");
    }

    @Test
    public void testExecuteNonPrimaryKeyDeleteCatchOkAppendsNotice() throws Exception {
        DeleteStmt stmt = new DeleteStmt(
                new TableRef(QualifiedName.of(Lists.newArrayList("db", "t")), null, NodePosition.ZERO),
                null,
                null);
        stmt.setOkInfoMessage("merge-on-read notice");

        DeleteMgr deleteMgr = new DeleteMgr();
        new MockUp<DeleteMgr>() {
            @Mock
            public void process(DeleteStmt s) throws QueryStateException {
                throw new QueryStateException(MysqlStateType.OK,
                        "{'label':'lbl','status':'VISIBLE','txnId':'42'}");
            }
        };

        QueryState state = StmtExecutor.executeNonPrimaryKeyDelete(stmt, deleteMgr, () -> "delete-stmt");

        Assertions.assertEquals(MysqlStateType.OK, state.getStateType());
        String info = state.getInfoMessage();
        Assertions.assertTrue(info.contains("'VISIBLE'"), "should keep delete job info: " + info);
        Assertions.assertTrue(info.contains("merge-on-read notice"), "should append notice: " + info);
    }

    @Test
    public void testExecuteNonPrimaryKeyDeleteNormalReturnWithEmptyNotice() throws Exception {
        DeleteStmt stmt = new DeleteStmt(
                new TableRef(QualifiedName.of(Lists.newArrayList("db", "t")), null, NodePosition.ZERO),
                null,
                null);
        stmt.setOkInfoMessage("");

        DeleteMgr deleteMgr = new DeleteMgr();
        new MockUp<DeleteMgr>() {
            @Mock
            public void process(DeleteStmt s) {
                // Normal return.
            }
        };

        QueryState state = StmtExecutor.executeNonPrimaryKeyDelete(stmt, deleteMgr, () -> "delete-stmt");

        Assertions.assertEquals(MysqlStateType.OK, state.getStateType());
        Assertions.assertTrue(state.getInfoMessage() == null || state.getInfoMessage().isEmpty(),
                "empty notice should be treated as no notice");
    }

    @Test
    public void testExecuteNonPrimaryKeyDeleteCatchErrorDoesNotAppend() throws Exception {
        DeleteStmt stmt = new DeleteStmt(
                new TableRef(QualifiedName.of(Lists.newArrayList("db", "t")), null, NodePosition.ZERO),
                null,
                null);
        stmt.setOkInfoMessage("merge-on-read notice");

        DeleteMgr deleteMgr = new DeleteMgr();
        new MockUp<DeleteMgr>() {
            @Mock
            public void process(DeleteStmt s) throws QueryStateException {
                throw new QueryStateException(MysqlStateType.ERR, "boom");
            }
        };

        QueryState state = StmtExecutor.executeNonPrimaryKeyDelete(stmt, deleteMgr, () -> "delete-stmt");

        Assertions.assertEquals(MysqlStateType.ERR, state.getStateType());
        Assertions.assertFalse(state.getInfoMessage() != null
                && state.getInfoMessage().contains("merge-on-read notice"),
                "notice must not be attached to a non-OK state");
    }

    @Test
    public void testAttachDeleteOkInfoUsesNoticeWhenExistingIsNull() {
        QueryState state = new QueryState();
        state.setOk(0L, 0, null);
        StmtExecutor.attachDeleteOkInfo(state, "notice");
        Assertions.assertEquals("notice", state.getInfoMessage());
    }

    @Test
    public void testAttachDeleteOkInfoAppendsToExistingOk() {
        QueryState state = new QueryState();
        state.setOk(5L, 0, "{'label':'lbl','status':'VISIBLE','txnId':'42'}");
        StmtExecutor.attachDeleteOkInfo(state, "DELETE on Duplicate Key table 'x' writes delete predicates");

        Assertions.assertEquals(MysqlStateType.OK, state.getStateType());
        Assertions.assertEquals(5L, state.getAffectedRows());
        String info = state.getInfoMessage();
        Assertions.assertTrue(info.contains("'VISIBLE'"), "should keep delete job info: " + info);
        Assertions.assertTrue(info.contains("Duplicate Key"), "should append notice: " + info);
    }

    @Test
    public void testAttachDeleteOkInfoUsesNoticeWhenExistingIsEmpty() {
        QueryState state = new QueryState();
        state.setOk(0L, 0, "");
        StmtExecutor.attachDeleteOkInfo(state, "notice");
        Assertions.assertEquals("notice", state.getInfoMessage());
    }

    @Test
    public void testAttachDeleteOkInfoNoOpOnNonOkState() {
        QueryState state = new QueryState();
        state.setError("boom");
        StmtExecutor.attachDeleteOkInfo(state, "notice");
        Assertions.assertEquals(MysqlStateType.ERR, state.getStateType(),
                "should not change a non-OK state");
    }

    @Test
    public void testAttachDeleteOkInfoNoOpOnEmptyNotice() {
        QueryState state = new QueryState();
        state.setOk(0L, 0, "existing");
        StmtExecutor.attachDeleteOkInfo(state, null);
        Assertions.assertEquals("existing", state.getInfoMessage());
        StmtExecutor.attachDeleteOkInfo(state, "");
        Assertions.assertEquals("existing", state.getInfoMessage());
    }

    /**
     * A retry that went through ExecuteExceptionHandler runs the plan that was rebuilt for it, so the
     * profile and the EXPLAIN ANALYZE rendering that close the statement have to describe that plan.
     * Reporting the plan the first attempt ran pairs the new coordinator's runtime counters with an
     * operator tree the query never executed, which shows up as missing or misattributed fragments.
     */
    @Test
    public void testProfileAndExplainAnalyzeAfterRetryUseTheReplannedPlan(@Mocked DefaultCoordinator coordinator)
            throws Exception {
        int oldRetryTime = Config.max_query_retry_time;
        Config.max_query_retry_time = 2;
        PLANNED_PLANS.clear();
        PROFILED_PLANS.clear();
        try {
            ConnectContext ctx = UtFrameUtils.createDefaultCtx();
            ConnectContext.threadLocalInfo.set(ctx);
            UUID queryId = UUIDUtil.genUUID();
            ctx.setQueryId(queryId);
            ctx.setExecutionId(UUIDUtil.toTUniqueId(queryId));
            // Keep the statement off the FE-side constant fast path so it goes through a coordinator.
            ctx.getSessionVariable().setEnableConstantExecuteInFE(false);
            String sql = "EXPLAIN ANALYZE SELECT 1";
            StatementBase stmt = SqlParser.parseSingleStatement(sql, SqlModeHelper.MODE_DEFAULT);
            stmt.setOrigStmt(new OriginStatement(sql, 0));
            StmtExecutor executor = new StmtExecutor(ctx, stmt);

            // This harness has no leader elected, so keep execute() on the local path.
            new MockUp<StmtExecutor>() {
                @Mock
                public boolean isForwardToLeader() {
                    return false;
                }
            };

            // No warehouse is registered in this harness; the counter is not what is under test.
            new MockUp<WarehouseMetricMgr>() {
                @Mock
                public static void increaseUnfinishedQueries(Long warehouseId, Long delta) {
                }
            };

            // A fresh plan per planning round, so the assertions can tell them apart by identity.
            new MockUp<StatementPlanner>() {
                @Mock
                public static ExecPlan plan(StatementBase ignoredStmt, ConnectContext ignoredCtx) {
                    ExecPlan plan = buildMinimalExecPlan(1);
                    PLANNED_PLANS.add(plan);
                    return plan;
                }
            };

            // Both the profile (ExecPlan#getProfilingPlan) and the EXPLAIN ANALYZE rendering reach the
            // plan through this one conversion, so it records every plan the wrap-up reports on.
            new MockUp<ProfilingExecPlan>() {
                @Mock
                public static ProfilingExecPlan buildFrom(ExecPlan execPlan) {
                    PROFILED_PLANS.add(execPlan);
                    return null;
                }
            };

            // The faked conversion above hands it a null plan, which the real analyzer cannot render.
            new MockUp<ExplainAnalyzer>() {
                @Mock
                public static String analyze(ProfilingExecPlan plan, RuntimeProfile profile,
                                             List<Integer> planNodeIds, boolean colorExplainOutput) {
                    return "";
                }
            };

            new MockUp<DefaultCoordinator.Factory>() {
                @Mock
                public DefaultCoordinator createQueryScheduler(ConnectContext context, List<PlanFragment> fragments,
                                                               List<ScanNode> scanNodes, TDescriptorTable descTable,
                                                               ExecPlan plan) {
                    return coordinator;
                }
            };

            AtomicInteger attempts = new AtomicInteger();
            new MockUp<DefaultCoordinator>() {
                @Mock
                public void execWithQueryDeployExecutor(ConnectContext context) {
                }

                // Non-null so the wrap-up actually walks into profile processing.
                @Mock
                public RuntimeProfile getQueryProfile() {
                    return new RuntimeProfile("Execution");
                }

                @Mock
                public RowBatch getNext() throws Exception {
                    if (attempts.incrementAndGet() == 1) {
                        throw new StarRocksException(InternalErrorCode.CANCEL_NODE_NOT_ALIVE_ERR,
                                "Backend node not found. Check if any backend node is down.");
                    }
                    return new RowBatch();
                }
            };

            executor.execute();

            Assertions.assertEquals(2, attempts.get(), "the failed attempt should have been retried");
            Assertions.assertEquals(2, PLANNED_PLANS.size(), "the retry must rebuild the exec plan");
            ExecPlan retriedPlan = PLANNED_PLANS.get(1);
            // One conversion for the profile, one for the EXPLAIN ANALYZE rendering.
            Assertions.assertEquals(2, PROFILED_PLANS.size(), "both wrap-up paths must have run");
            for (ExecPlan profiled : PROFILED_PLANS) {
                Assertions.assertSame(retriedPlan, profiled,
                        "profile and EXPLAIN ANALYZE must describe the plan the retry actually ran");
            }
        } finally {
            Config.max_query_retry_time = oldRetryTime;
        }
    }

    // ---- the state a query's profile reports ----

    // Query State of the profile snapshots taken while an attempt runs, and of the final profiles.
    private static final List<String> SNAPSHOT_STATES = Lists.newArrayList();
    private static final List<String> FINAL_STATES = Lists.newArrayList();
    // Whether the state said "running" each time a failed attempt was handed over to be retried.
    private static final List<Boolean> RUNNING_AT_RETRY = Lists.newArrayList();

    private interface FetchResult {
        RowBatch next(ConnectContext ctx) throws Exception;
    }

    // What the coordinator hands out when a BE failed, or the query was killed, and the BE sent its statistics along:
    // the state is an error by then, and the batch carries the failure instead of an exception.
    private static RowBatch failedBatch(ConnectContext ctx, InternalErrorCode code, String msg) {
        ctx.getState().setError(msg);
        RowBatch batch = new RowBatch();
        batch.setStatus(Status.internalError(msg));
        batch.setInternalErrorCode(code);
        PQueryStatistics statistics = new PQueryStatistics();
        statistics.scanRows = 7L;
        statistics.returnedRows = 0L;
        batch.setQueryStatistics(statistics);
        return batch;
    }

    private static String queryStateOf(RuntimeProfile profile) {
        return profile.getChild("Summary").getInfoString(ProfileManager.QUERY_STATE);
    }

    // Runs "SELECT 1" with a profile through execute(). Attempt n ends the way fetches[n - 1] says.
    private static ConnectContext runProfiledQuery(DefaultCoordinator coordinator, FetchResult... fetches)
            throws Exception {
        SNAPSHOT_STATES.clear();
        FINAL_STATES.clear();
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ConnectContext.threadLocalInfo.set(ctx);
        UUID queryId = UUIDUtil.genUUID();
        ctx.setQueryId(queryId);
        ctx.setExecutionId(UUIDUtil.toTUniqueId(queryId));
        ctx.getSessionVariable().setEnableProfile(true);
        // Keep the statement off the FE-side constant fast path so it goes through a coordinator.
        ctx.getSessionVariable().setEnableConstantExecuteInFE(false);
        // A command starts from a state that is neither finished nor failed.
        ctx.getState().reset();
        String sql = "SELECT 1";
        StatementBase stmt = SqlParser.parseSingleStatement(sql, SqlModeHelper.MODE_DEFAULT);
        stmt.setOrigStmt(new OriginStatement(sql, 0));
        StmtExecutor executor = new StmtExecutor(ctx, stmt);

        // This harness has no leader elected, so keep execute() on the local path.
        new MockUp<StmtExecutor>() {
            @Mock
            public boolean isForwardToLeader() {
                return false;
            }
        };
        // No warehouse is registered in this harness; the counter is not what is under test.
        new MockUp<WarehouseMetricMgr>() {
            @Mock
            public static void increaseUnfinishedQueries(Long warehouseId, Long delta) {
            }
        };
        new MockUp<StatementPlanner>() {
            @Mock
            public static ExecPlan plan(StatementBase ignoredStmt, ConnectContext ignoredCtx) {
                return buildMinimalExecPlan(1);
            }
        };
        new MockUp<DefaultCoordinator.Factory>() {
            @Mock
            public DefaultCoordinator createQueryScheduler(ConnectContext context, List<PlanFragment> fragments,
                                                           List<ScanNode> scanNodes, TDescriptorTable descTable,
                                                           ExecPlan plan) {
                return coordinator;
            }
        };
        // The minimal plan has no sinks for the real conversion to visit.
        new MockUp<ProfilingExecPlan>() {
            @Mock
            public static ProfilingExecPlan buildFrom(ExecPlan execPlan) {
                return null;
            }
        };
        AtomicInteger attempts = new AtomicInteger();
        new MockUp<DefaultCoordinator>() {
            @Mock
            public void execWithQueryDeployExecutor(ConnectContext context) {
            }

            // Non-null so the wrap-up actually walks into profile processing.
            @Mock
            public RuntimeProfile getQueryProfile() {
                return new RuntimeProfile("Execution");
            }

            @Mock
            public void setTopProfileSupplier(Supplier<RuntimeProfile> supplier) {
                if (supplier != null) {
                    SNAPSHOT_STATES.add(queryStateOf(supplier.get()));
                }
            }

            @Mock
            public boolean tryProcessProfileAsync(Consumer<Boolean> task) {
                FINAL_STATES.add(queryStateOf(Deencapsulation.getField(executor, "profile")));
                return false;
            }

            @Mock
            public RowBatch getNext() throws Exception {
                return fetches[attempts.getAndIncrement()].next(ctx);
            }
        };

        executor.execute();
        Assertions.assertEquals(fetches.length, attempts.get());
        return ctx;
    }

    @Test
    public void testFinalProfileOfSucceededQueryIsFinished(@Mocked DefaultCoordinator coordinator) throws Exception {
        ConnectContext ctx = runProfiledQuery(coordinator, c -> new RowBatch());

        Assertions.assertEquals(List.of("Running"), SNAPSHOT_STATES);
        Assertions.assertEquals(List.of("Finished"), FINAL_STATES);
        Assertions.assertEquals(MysqlStateType.EOF, ctx.getState().getStateType());
    }

    @Test
    public void testFinalProfileOfQueryFailedOnBackendIsError(@Mocked DefaultCoordinator coordinator) throws Exception {
        ConnectContext ctx = runProfiledQuery(coordinator,
                c -> failedBatch(c, InternalErrorCode.INTERNAL_ERR, "Expr evaluate meet error"));

        Assertions.assertEquals(List.of("Error"), FINAL_STATES);
        Assertions.assertTrue(ctx.getState().isError());
        Assertions.assertTrue(ctx.getState().getErrorMessage().contains("Expr evaluate meet error"));
    }

    @Test
    public void testFinalProfileOfQueryFailedInFrontendIsError(@Mocked DefaultCoordinator coordinator) throws Exception {
        // Nothing but the exception tells that the client is gone: no BE reported a failure.
        ConnectContext ctx = runProfiledQuery(coordinator, c -> {
            throw new IOException("Broken pipe");
        });

        Assertions.assertEquals(List.of("Error"), FINAL_STATES);
        Assertions.assertTrue(ctx.getState().isError());
        Assertions.assertEquals(QueryState.ErrType.IO_ERR, ctx.getState().getErrType());
    }

    @Test
    public void testFinalProfileOfFailureWithoutMessageIsError(@Mocked DefaultCoordinator coordinator) throws Exception {
        // What sending the result throws after the FE closed the channel of a client that left during planning.
        ConnectContext ctx = runProfiledQuery(coordinator, c -> {
            throw new ClosedChannelException();
        });

        Assertions.assertEquals(List.of("Error"), FINAL_STATES);
        Assertions.assertTrue(ctx.getState().isError());
        Assertions.assertEquals(QueryState.ErrType.IO_ERR, ctx.getState().getErrType());
    }

    @Test
    public void testFinalProfileOfQueryFailedWithErrorIsError(@Mocked DefaultCoordinator coordinator) throws Exception {
        ConnectContext ctx = runProfiledQuery(coordinator, c -> {
            throw new OutOfMemoryError("Java heap space");
        });

        Assertions.assertEquals(List.of("Error"), FINAL_STATES);
        Assertions.assertTrue(ctx.getState().isError());
        Assertions.assertEquals(QueryState.ErrType.INTERNAL_ERR, ctx.getState().getErrType());
    }

    @Test
    public void testProfileOfRetriedQueryReportsTheRunningAttempt(@Mocked DefaultCoordinator coordinator)
            throws Exception {
        int oldRetryTime = Config.max_query_retry_time;
        Config.max_query_retry_time = 2;
        try {
            ConnectContext ctx = runProfiledQuery(coordinator,
                    c -> failedBatch(c, InternalErrorCode.CANCEL_NODE_NOT_ALIVE_ERR, "Backend node not found."),
                    c -> new RowBatch());

            Assertions.assertEquals(List.of("Running", "Running"), SNAPSHOT_STATES);
            Assertions.assertEquals(List.of("Finished"), FINAL_STATES);
            Assertions.assertEquals(MysqlStateType.EOF, ctx.getState().getStateType());
            Assertions.assertEquals("", ctx.getState().getErrorMessage());
            Assertions.assertTrue(ctx.getState().isQuery(), "the retry is still audited as a query");
        } finally {
            Config.max_query_retry_time = oldRetryTime;
        }
    }

    @Test
    public void testQueryStaysRunningWhileItsRetryIsPrepared(@Mocked DefaultCoordinator coordinator) throws Exception {
        RUNNING_AT_RETRY.clear();
        new MockUp<ExecuteExceptionHandler>() {
            @Mock
            public static void handle(Exception e, ExecuteExceptionHandler.RetryContext context) {
                // A client that disconnects now stops the query only if its state says it is running.
                RUNNING_AT_RETRY.add(ConnectContext.get().getState().isRunning());
            }
        };
        int oldRetryTime = Config.max_query_retry_time;
        Config.max_query_retry_time = 2;
        try {
            runProfiledQuery(coordinator, c -> {
                throw new RpcException("host", "connection refused");
            }, c -> new RowBatch());

            Assertions.assertEquals(List.of(true), RUNNING_AT_RETRY);
            Assertions.assertEquals(List.of("Finished"), FINAL_STATES);
        } finally {
            Config.max_query_retry_time = oldRetryTime;
        }
    }

    @Test
    public void testStatisticsOfFailedBatchKeepTheErrorState() {
        for (boolean isOutfileQuery : new boolean[] {false, true}) {
            ConnectContext ctx = UtFrameUtils.createDefaultCtx();
            ctx.setQueryId(UUIDUtil.genUUID());
            StatementBase stmt = SqlParser.parseSingleStatement("select 1", SqlModeHelper.MODE_DEFAULT);
            stmt.setOrigStmt(new OriginStatement("select 1", 0));
            StmtExecutor executor = new StmtExecutor(ctx, stmt);

            RowBatch batch = failedBatch(ctx, InternalErrorCode.INTERNAL_ERR, "disk full");
            executor.processQueryStatisticsFromResult(batch, null, isOutfileQuery);

            Assertions.assertTrue(ctx.getState().isError(), "isOutfileQuery=" + isOutfileQuery);
            Assertions.assertEquals(7L, executor.getQueryStatisticsForAuditLog().scanRows);
        }
    }

    // ---- a plain insert on never-written partitions that lost the race at commit is retried once ----

    private static final AtomicInteger DML_ATTEMPTS = new AtomicInteger();
    private static final AtomicBoolean PLAN_PLAIN_INSERT = new AtomicBoolean();
    // The transaction id each planning attempt found on the statement.
    private static final List<Long> PLAN_TXN_IDS = Lists.newArrayList();
    // Whether each planning attempt found the statement without a resolved target table.
    private static final List<Boolean> PLAN_TARGET_WAS_NULL = Lists.newArrayList();
    // clearExternalResources() calls on the coordinator, sampled when each DML attempt starts.
    private static final AtomicInteger COORD_CLEARS = new AtomicInteger();
    private static final List<Integer> COORD_CLEARS_AT_ATTEMPT_START = Lists.newArrayList();
    // Transactions StatementPlanner.abortTransaction was asked to abort, by id.
    private static final List<Long> ABORTED_TXN_IDS = Lists.newArrayList();
    // The executor under test, for a test that cancels it from inside a stub.
    private static final AtomicReference<StmtExecutor> EXECUTOR = new AtomicReference<>();
    // The table planning attempt n resolves the target to.
    private static final AtomicReference<Function<Integer, Table>> PLAN_TARGET_OF = new AtomicReference<>();

    private static ConnectContext newInsertCtx() {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ConnectContext.threadLocalInfo.set(ctx);
        UUID queryId = UUIDUtil.genUUID();
        ctx.setQueryId(queryId);
        ctx.setExecutionId(UUIDUtil.toTUniqueId(queryId));
        return ctx;
    }

    // Runs an INSERT through execute() with the plan and handleDMLStmt stubbed (the profile wrapper
    // around it is real): the plan is flagged (or not) as a plain insert on empty partitions, and
    // attempt n fails with failureOfAttempt(n) the way handleDMLStmt reports a failure, or succeeds
    // when that is null. Each plan "begins" a transaction by stamping a txn id on the statement, and
    // resolves the target to the same table every time.
    private static void executeInsertWithStubbedDml(ConnectContext ctx, boolean plainInsertOnEmptyPartitions,
                                                    Function<Integer, Throwable> failureOfAttempt,
                                                    List<TUniqueId> executionIds,
                                                    DefaultCoordinator coordinator) throws Exception {
        Table table = new Table(Table.TableType.OLAP);
        executeInsertWithStubbedDml(ctx, plainInsertOnEmptyPartitions, failureOfAttempt, executionIds, coordinator,
                plan -> table);
    }

    // As above, with planning attempt n resolving the target to targetOfPlan(n).
    private static void executeInsertWithStubbedDml(ConnectContext ctx, boolean plainInsertOnEmptyPartitions,
                                                    Function<Integer, Throwable> failureOfAttempt,
                                                    List<TUniqueId> executionIds,
                                                    DefaultCoordinator coordinator,
                                                    Function<Integer, Table> targetOfPlan) throws Exception {
        InsertStmt stmt = (InsertStmt) SqlParser.parseSingleStatement(
                "INSERT INTO t0 SELECT 1", SqlModeHelper.MODE_DEFAULT);
        StmtExecutor executor = new StmtExecutor(ctx, stmt);
        EXECUTOR.set(executor);
        PLAN_TARGET_OF.set(targetOfPlan);
        COORD_CLEARS.set(0);
        COORD_CLEARS_AT_ATTEMPT_START.clear();
        new MockUp<DefaultCoordinator>() {
            @Mock
            public void clearExternalResources() {
                COORD_CLEARS.incrementAndGet();
            }
        };

        // This harness has no leader elected, so keep execute() on the local path.
        new MockUp<StmtExecutor>() {
            @Mock
            public boolean isForwardToLeader() {
                return false;
            }

            @Mock
            public void handleDMLStmt(Invocation invocation, ExecPlan execPlan, DmlStmt dmlStmt) throws Exception {
                int attempt = DML_ATTEMPTS.incrementAndGet();
                executionIds.add(ctx.getExecutionId());
                COORD_CLEARS_AT_ATTEMPT_START.add(COORD_CLEARS.get());
                // What the real handleDMLStmt does first: this attempt's coordinator becomes the executor's.
                Field coordField = StmtExecutor.class.getDeclaredField("coord");
                coordField.setAccessible(true);
                coordField.set(invocation.getInvokedInstance(), coordinator);
                // And what it does next: a statement cancelled by now does not run.
                StmtExecutor self = invocation.getInvokedInstance();
                Throwable failure = self.isCancelled() ? new StarRocksException("Statement has been cancelled")
                        : failureOfAttempt.apply(attempt);
                if (failure != null) {
                    // What handleDMLStmt leaves behind on a failure: the error state, and the cause
                    // wrapped once more.
                    ctx.getState().setError(failure.getMessage());
                    throw new StarRocksException(failure.getMessage(), failure);
                }
                ctx.getState().setOk();
            }
        };
        // No warehouse is registered in this harness; the counter is not what is under test.
        new MockUp<WarehouseMetricMgr>() {
            @Mock
            public static void increaseUnfinishedQueries(Long warehouseId, Long delta) {
                // nothing to count in this harness
            }
        };
        PLAN_COUNT.set(0);
        DML_ATTEMPTS.set(0);
        PLAN_TXN_IDS.clear();
        PLAN_TARGET_WAS_NULL.clear();
        ABORTED_TXN_IDS.clear();
        PLAN_PLAIN_INSERT.set(plainInsertOnEmptyPartitions);
        new MockUp<StatementPlanner>() {
            @Mock
            public static ExecPlan plan(StatementBase plannedStmt, ConnectContext ignoredCtx) {
                // StatementPlanner.beginTransaction only opens a transaction for a statement that
                // carries none; record what this attempt found and stamp this attempt's.
                PLAN_TXN_IDS.add(((DmlStmt) plannedStmt).getTxnId());
                ((DmlStmt) plannedStmt).setTxnId(1000 + PLAN_COUNT.incrementAndGet());
                // InsertAnalyzer resolves the target only when the statement carries none; record that and
                // leave a resolved target behind, as analysis does.
                InsertStmt planned = (InsertStmt) plannedStmt;
                PLAN_TARGET_WAS_NULL.add(planned.getTargetTable() == null);
                planned.setTargetTable(PLAN_TARGET_OF.get().apply(PLAN_COUNT.get()));
                ExecPlan plan = buildMinimalExecPlan(1);
                plan.setPlainInsertOnEmptyPartitions(PLAN_PLAIN_INSERT.get());
                return plan;
            }

            @Mock
            public static void abortTransaction(DmlStmt dmlStmt, ConnectContext ignoredCtx, String errMsg) {
                ABORTED_TXN_IDS.add(dmlStmt.getTxnId());
            }
        };

        executor.execute();
    }

    // The conflict as it reaches StmtExecutor: thrown by DatabaseTransactionMgr under the commit lock and
    // wrapped by GlobalTransactionMgr.retryCommitOnRateLimitExceeded.
    private static Throwable plainInsertCommitConflict() {
        String msg = "partition 10001 of table t0 received other writes while this INSERT was planned as a "
                + "plain insert on an empty partition, retry the statement";
        return new StarRocksException("fail to execute commit task: " + msg,
                new PlainInsertOnEmptyPartitionsConflictException(msg));
    }

    @Test
    public void testPlainInsertOnEmptyPartitionsConflictIsRetriedOnce(@Mocked DefaultCoordinator coordinator)
            throws Exception {
        ConnectContext ctx = newInsertCtx();
        ctx.getSessionVariable().setEnableProfile(true);
        List<TUniqueId> executionIds = Lists.newArrayList();
        List<String> removedProfiles = Lists.newArrayList();
        new MockUp<ProfileManager>() {
            @Mock
            public void removeProfile(String queryId) {
                removedProfiles.add(queryId);
            }
        };

        executeInsertWithStubbedDml(ctx, true, attempt -> attempt == 1 ? plainInsertCommitConflict() : null,
                executionIds, coordinator);

        Assertions.assertEquals(2, DML_ATTEMPTS.get(), "the lost race must be retried once");
        Assertions.assertEquals(2, PLAN_COUNT.get(),
                "the retry must re-plan: that is where it sees the advanced partition version");
        Assertions.assertNotEquals(executionIds.get(0), executionIds.get(1),
                "the retry runs under a new execution id, so it gets a new transaction label");
        // The first attempt's transaction was aborted; the statement must not carry its id into the
        // re-plan, or StatementPlanner.beginTransaction would keep it instead of opening a new one.
        Assertions.assertEquals(2, PLAN_TXN_IDS.size());
        Assertions.assertTrue(PLAN_TXN_IDS.stream().allMatch(txnId -> txnId == DmlStmt.INVALID_TXN_ID),
                "planning attempts saw txn ids " + PLAN_TXN_IDS);
        // The target the first attempt resolved is dropped too, so the re-plan resolves the name again,
        // the same way beginTransaction does for the new transaction: a table replaced in between is then
        // either consistently written or consistently rejected.
        Assertions.assertEquals(List.of(true, true), PLAN_TARGET_WAS_NULL,
                "the re-plan must not reuse the first attempt's target table");
        // The first attempt's coordinator may hold connector scan resources (INSERT ... SELECT from an
        // external table); they are released before the retry replaces it, not only at the very end.
        Assertions.assertEquals(List.of(0, 1), COORD_CLEARS_AT_ATTEMPT_START,
                "the first coordinator must be cleared before the second attempt starts");
        // The failed attempt's profile is dropped, not queued: the async profile task would read the
        // executor's coord and profile, which the retry replaces.
        Assertions.assertEquals(List.of(DebugUtil.printId(executionIds.get(0))), removedProfiles);
        Assertions.assertFalse(ctx.getState().isError(), ctx.getState().getErrorMessage());
    }

    @Test
    public void testDMLCancelledWhileItsCoordinatorIsCreatedDoesNotRun(@Mocked DefaultCoordinator coordinator)
            throws Exception {
        // A KILL that lands while the statement is being planned, or while its coordinator is being created
        // (for the conflict retry: after the first coordinator finished), can only cancel the coordinator the
        // executor holds at that moment, which is not the one about to run. handleDMLStmt must re-read the
        // flag once the new coordinator is installed, or a killed statement would still write and commit.
        MetricRepo.init();
        ConnectContext ctx = newInsertCtx();
        InsertStmt stmt = (InsertStmt) SqlParser.parseSingleStatement(
                "INSERT INTO t0 SELECT 1", SqlModeHelper.MODE_DEFAULT);
        StmtExecutor executor = new StmtExecutor(ctx, stmt);
        Table targetTable = tableWithTraits(Table.TableType.BLACKHOLE, BlackHoleTable.WRITE_TRAITS);
        new MockUp<InsertStmt>() {
            @Mock
            public Table getTargetTable() {
                return targetTable;
            }
        };
        new MockUp<DefaultCoordinator.Factory>() {
            @Mock
            public DefaultCoordinator createInsertScheduler(ConnectContext context, List<PlanFragment> fragments,
                                                            List<ScanNode> scanNodes,
                                                            TDescriptorTable descTable, ExecPlan plan) {
                executor.cancel("killed while the coordinator was being created");
                return coordinator;
            }
        };
        AtomicInteger executions = new AtomicInteger();
        new MockUp<DefaultCoordinator>() {
            @Mock
            public void exec() {
                executions.incrementAndGet();
            }
        };

        Exception ex = Assertions.assertThrows(Exception.class,
                () -> executor.handleDMLStmt(buildMinimalExecPlan(1), stmt));

        Assertions.assertTrue(ex.getMessage() != null && ex.getMessage().contains("cancelled"), ex.getMessage());
        Assertions.assertEquals(0, executions.get(), "a cancelled statement must not run its coordinator");
        Assertions.assertTrue(ctx.getState().isError());
    }

    @Test
    public void testPlainInsertRetryFailsWhenTheTargetTableWasReplaced(@Mocked DefaultCoordinator coordinator)
            throws Exception {
        // Between the attempts the name was swapped, or dropped and re-created, so the re-plan resolves another
        // table. The statement keeps one-way state from its first analysis (usePartialUpdate is set only for a
        // primary key target and never cleared), so running it against the replacement is not safe: the retry
        // gives up and releases the transaction its re-plan opened.
        ConnectContext ctx = newInsertCtx();
        Table firstTable = new Table(1, "t0", Table.TableType.OLAP, Lists.newArrayList());
        Table replacement = new Table(2, "t0", Table.TableType.OLAP, Lists.newArrayList());

        executeInsertWithStubbedDml(ctx, true, attempt -> plainInsertCommitConflict(), Lists.newArrayList(),
                coordinator, plan -> plan == 1 ? firstTable : replacement);

        Assertions.assertEquals(1, DML_ATTEMPTS.get(), "the retry must not run against another table");
        Assertions.assertEquals(2, PLAN_COUNT.get());
        Assertions.assertEquals(List.of(1002L), ABORTED_TXN_IDS, "the re-plan's transaction must be released");
        Assertions.assertTrue(ctx.getState().isError());
        Assertions.assertTrue(ctx.getState().getErrorMessage().contains("was replaced"),
                ctx.getState().getErrorMessage());
    }

    @Test
    public void testCancellationAfterTheRetryIsDecidedStillReachesTheRetry(@Mocked DefaultCoordinator coordinator)
            throws Exception {
        // The retry is decided once, where the failed attempt's profile is dropped. A KILL landing right after
        // must not make a second check decline the retry: that profile is gone, so the statement would end
        // with none. The retry runs instead and is stopped by handleDMLStmt's own cancellation check, which
        // leaves that attempt's profile behind.
        ConnectContext ctx = newInsertCtx();
        ctx.getSessionVariable().setEnableProfile(true);
        List<TUniqueId> executionIds = Lists.newArrayList();
        List<String> removedProfiles = Lists.newArrayList();
        new MockUp<ProfileManager>() {
            @Mock
            public void removeProfile(String queryId) {
                removedProfiles.add(queryId);
                EXECUTOR.get().cancel("killed after the retry was decided");
            }
        };

        executeInsertWithStubbedDml(ctx, true, attempt -> attempt == 1 ? plainInsertCommitConflict() : null,
                executionIds, coordinator);

        Assertions.assertEquals(2, DML_ATTEMPTS.get(), "the decided retry must start and be stopped by its own check");
        Assertions.assertEquals(List.of(DebugUtil.printId(executionIds.get(0))), removedProfiles,
                "only the attempt that is retried loses its profile");
        Assertions.assertTrue(ctx.getState().isError());
        Assertions.assertTrue(ctx.getState().getErrorMessage().contains("cancelled"), ctx.getState().getErrorMessage());
    }

    @Test
    public void testPlainInsertOnEmptyPartitionsConflictIsRetriedOnlyOnce(@Mocked DefaultCoordinator coordinator)
            throws Exception {
        ConnectContext ctx = newInsertCtx();
        List<TUniqueId> executionIds = Lists.newArrayList();

        executeInsertWithStubbedDml(ctx, true, attempt -> plainInsertCommitConflict(), executionIds, coordinator);

        Assertions.assertEquals(2, DML_ATTEMPTS.get());
        Assertions.assertEquals(2, PLAN_COUNT.get());
        Assertions.assertTrue(ctx.getState().isError());
        Assertions.assertTrue(ctx.getState().getErrorMessage().contains("received other writes"),
                ctx.getState().getErrorMessage());
    }

    @Test
    public void testPlainInsertOnEmptyPartitionsConflictNotRetriedForOtherPlansOrFailures(
            @Mocked DefaultCoordinator coordinator) throws Exception {
        // The same conflict on a plan that was not a plain insert on empty partitions: not ours to retry.
        ConnectContext ctx = newInsertCtx();
        executeInsertWithStubbedDml(ctx, false, attempt -> plainInsertCommitConflict(), Lists.newArrayList(),
                coordinator);
        Assertions.assertEquals(1, DML_ATTEMPTS.get());
        Assertions.assertEquals(1, PLAN_COUNT.get());
        Assertions.assertTrue(ctx.getState().isError());

        // A flagged plan failing at commit for any other reason: no retry either.
        ctx = newInsertCtx();
        executeInsertWithStubbedDml(ctx, true, attempt -> new StarRocksException(
                "fail to execute commit task: disable_load_job is set to true, all load jobs are prevented",
                new TransactionCommitFailedException("disable_load_job is set to true, all load jobs are prevented")),
                Lists.newArrayList(), coordinator);
        Assertions.assertEquals(1, DML_ATTEMPTS.get());
        Assertions.assertEquals(1, PLAN_COUNT.get());
        Assertions.assertTrue(ctx.getState().isError());
    }

    // A bare table of the given type that INSERT treats like the table class whose write traits it carries.
    private static Table tableWithTraits(Table.TableType type, Set<TableWriteTrait> traits) {
        return new Table(type) {
            @Override
            public Set<TableWriteTrait> getWriteTraits() {
                return traits;
            }
        };
    }
}
