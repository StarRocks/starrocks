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

package com.starrocks.alter;

import com.google.gson.JsonObject;
import com.starrocks.alter.LakeOnlineRewriteJobBase.PendingPartitionPlan;
import com.starrocks.alter.reshard.presplit.Estimates;
import com.starrocks.alter.reshard.presplit.InternalPartitionScanContext;
import com.starrocks.alter.reshard.presplit.SampleSet;
import com.starrocks.alter.reshard.presplit.Sampler;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.FlatJsonConfig;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.Tablet;
import com.starrocks.catalog.TabletInvertedIndex;
import com.starrocks.catalog.TabletMeta;
import com.starrocks.catalog.Tuple;
import com.starrocks.catalog.Variant;
import com.starrocks.common.Config;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReportException;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.proc.RollupProcDir;
import com.starrocks.common.util.ParseUtil;
import com.starrocks.common.util.concurrent.MarkedCountDownLatch;
import com.starrocks.lake.LakeTablet;
import com.starrocks.persist.EditLog;
import com.starrocks.persist.OriginStatementInfo;
import com.starrocks.persist.WALApplier;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.ast.CreateSyncMVStmt;
import com.starrocks.sql.ast.CreateTableStmt;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.system.ComputeNode;
import com.starrocks.task.AgentBatchTask;
import com.starrocks.task.AgentTask;
import com.starrocks.task.CreateReplicaTask;
import com.starrocks.thrift.TCreateTabletReq;
import com.starrocks.thrift.TStorageType;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.InsertTxnCommitAttachment;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.TransactionStatus;
import com.starrocks.type.IntegerType;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import com.starrocks.warehouse.cngroup.ComputeResource;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class LakeRangeRollupJobTest {
    private static ConnectContext connectContext;
    private static final String DB_NAME = "db_lake_range_rollup_test";
    private static Database db;
    private OlapTable table;

    /** The base (origin) index meta id derived from the test table. */
    private long baseIndexMetaId;
    private long dbId;
    private long tableId;

    @BeforeAll
    public static void setUp() throws Exception {
        UtFrameUtils.createMinStarRocksCluster(RunMode.SHARED_DATA);
        connectContext = UtFrameUtils.createDefaultCtx();
        UtFrameUtils.stopBackgroundSchemaChangeHandler(60000);
    }

    @BeforeEach
    public void before() throws Exception {
        GlobalStateMgr.getCurrentState().getLocalMetastore().createDb(DB_NAME);
        connectContext.setDatabase(DB_NAME);
        db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        String sql = "create table t_rollup (k1 int, k2 int, v1 int)\n"
                + "order by(k1, k2)\n"
                + "properties('replication_num' = '1');";
        CreateTableStmt createTableStmt = (CreateTableStmt) UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
        GlobalStateMgr.getCurrentState().getLocalMetastore().createTable(createTableStmt);
        table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getFullName(), "t_rollup");
        baseIndexMetaId = table.getBaseIndexMetaId();
        dbId = db.getId();
        tableId = table.getId();
    }

    @AfterEach
    public void after() throws Exception {
        GlobalStateMgr.getCurrentState().getLocalMetastore().dropDb(connectContext, DB_NAME, true);
    }

    private LakeRangeRollupJob createSyncJob(String query) throws Exception {
        return createSyncJob(table, query);
    }

    private LakeRangeRollupJob createSyncJob(OlapTable baseTable, String query) throws Exception {
        MaterializedViewHandler handler = GlobalStateMgr.getCurrentState().getRollupHandler();
        CreateSyncMVStmt stmt = (CreateSyncMVStmt) UtFrameUtils.parseStmtWithNewParser(
                "create materialized view mv_range as " + query, connectContext);
        handler.processCreateMaterializedView(stmt, db, baseTable);
        LakeRangeRollupJob job = assertInstanceOf(LakeRangeRollupJob.class,
                handler.getAlterJobsV2().values().iterator().next());
        handler.clearJobs();
        return job;
    }

    /**
     * A load planned right after the job enters WAITING_TXN must get a schema param and a partition param that
     * list the same indexes, or the compute node rejects it.
     */
    @Test
    public void testLoadPlannedRightAfterPendingMatchesSinkIndexes() throws Exception {
        new MockUp<WarehouseManager>(GlobalStateMgr.getCurrentState().getWarehouseMgr().getClass()) {
            @Mock
            public ComputeNode getComputeNodeAssignedToTablet(ComputeResource computeResource, long tabletId) {
                ComputeNode cn = new ComputeNode(1000L, "127.0.0.1", 9050);
                cn.setAlive(true);
                return cn;
            }
        };
        new MockUp<LakeRollupJob>() {
            @Mock
            public static void sendAgentTaskAndWait(AgentBatchTask batchTask,
                    MarkedCountDownLatch<Long, Long> countDownLatch, long timeoutSeconds) {
            }
        };
        LakeRangeRollupJob job = createSyncJob("select k2, count(v1) from t_rollup where k1 > 0 group by k2");
        job.setSampler(stubSamplerReturning(List.of()));
        ConcurrentLoad.assertSinkIndexesMatch(db, table);

        job.runPendingJob();

        assertEquals(AlterJobV2.JobState.WAITING_TXN, job.getJobState());
        ConcurrentLoad.assertSinkIndexesMatch(db, table);
    }

    /**
     * date_trunc accepts only a string literal unit and time_slice only an integer literal interval. truncate
     * returns a DECIMAL only for an integer literal scale, and DOUBLE otherwise. The leader analyzes the stored
     * definition again before it builds the shadow index, and cancels the job or builds the index with another
     * type unless those literals stayed bare.
     */
    @ParameterizedTest
    @CsvSource(value = {
            "date_trunc('day', dt); date_trunc('day'",
            "time_slice(dt, interval 5 minute); INTERVAL 5 minute",
            "truncate(dec, 2); truncate(`dec`, 2)"
    }, delimiter = ';')
    public void testSyncLiteralOnlyArgumentSurvivesShadowBuild(String projection, String expectedProjection)
            throws Exception {
        new MockUp<WarehouseManager>(GlobalStateMgr.getCurrentState().getWarehouseMgr().getClass()) {
            @Mock
            public ComputeNode getComputeNodeAssignedToTablet(ComputeResource computeResource, long tabletId) {
                ComputeNode cn = new ComputeNode(1000L, "127.0.0.1", 9050);
                cn.setAlive(true);
                return cn;
            }
        };
        new MockUp<LakeRollupJob>() {
            @Mock
            public static void sendAgentTaskAndWait(AgentBatchTask batchTask,
                    MarkedCountDownLatch<Long, Long> countDownLatch, long timeoutSeconds) {
            }
        };
        CreateTableStmt createTableStmt = (CreateTableStmt) UtFrameUtils.parseStmtWithNewParser(
                "create table t_literal (k1 int, dt datetime, dec decimal(18,4)) order by(k1) "
                        + "properties('replication_num' = '1')",
                connectContext);
        GlobalStateMgr.getCurrentState().getLocalMetastore().createTable(createTableStmt);
        OlapTable literalTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getFullName(), "t_literal");
        LakeRangeRollupJob job = createSyncJob(literalTable, "select k1, " + projection + " as v "
                + "from t_literal where date_trunc('month', dt) = '2022-02-01'");
        job.setSampler(stubSamplerReturning(List.of()));

        job.runPendingJob();

        assertEquals(AlterJobV2.JobState.WAITING_TXN, job.getJobState());
        MaterializedIndexMeta meta = literalTable.getIndexMetaByMetaId(job.getShadowIndexMetaId());
        Column value = meta.getSchema().get(1);
        assertEquals(value.getType(), value.getDefineExpr().getType());
        String restored = ExprToSql.toSqlWithoutTbl(value.getDefineExpr());
        assertTrue(restored.contains(expectedProjection), restored);
        MaterializedIndexMeta image = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(meta), MaterializedIndexMeta.class);
        literalTable.getIndexMetaIdToMeta().put(image.getIndexMetaId(), image);
        image = literalTable.resolveSyncMvDefinition(image.getIndexMetaId());
        assertEquals(MaterializedIndexMeta.SyncMvState.NORMAL, image.getSyncMvStatus().state());
        assertEquals(restored, ExprToSql.toSqlWithoutTbl(image.getSchema().get(1).getDefineExpr()));
        assertEquals(ExprToSql.toSqlWithoutTbl(meta.getWhereClause()), ExprToSql.toSqlWithoutTbl(image.getWhereClause()));
    }

    @Test
    public void testSyncDefinitionsAndBaseRewriteInputSurviveJournal() throws Exception {
        LakeRangeRollupJob job = createSyncJob("select k2 + 1 as derived, count(v1), bitmap_agg(v1), "
                + "hll_union(hll_hash(v1)), avg_union(avg_state(v1)) as avg_value "
                + "from t_rollup where k1 > 0 group by k2 + 1");
        assertTrue(job.isSyncMaterializedView());
        List<Column> original = job.getShadowSchema();
        LakeRangeRollupJob copied = (LakeRangeRollupJob) job.copyForPersist();
        assertNotSame(original.get(0), copied.getShadowSchema().get(0));
        for (AlterJobV2.JobState state : List.of(AlterJobV2.JobState.PENDING, AlterJobV2.JobState.WAITING_TXN,
                AlterJobV2.JobState.RUNNING, AlterJobV2.JobState.FINISHED_REWRITING, AlterJobV2.JobState.FINISHED)) {
            copied.setJobState(state);
            LakeRangeRollupJob restored = (LakeRangeRollupJob) GsonUtils.GSON.fromJson(
                    GsonUtils.GSON.toJson(copied), AlterJobV2.class);
            assertTrue(restored.isSyncMaterializedView());
            restored.beforeShadowBuild();
            assertSame(restored.getShadowSchema().get(0),
                    ((List<Column>) Deencapsulation.getField(restored, "rollupSortKeyColumns")).get(0));
            for (int i = 0; i < original.size(); i++) {
                Column column = restored.getShadowSchema().get(i);
                assertEquals(original.get(i).getType(), column.getType());
                assertEquals(original.get(i).getUniqueId(), column.getUniqueId());
            }
            assertEquals(List.of("`k1`", "`k2`", "`v1`"), restored.rewriteSelectColumnNames(table));
            assertEquals(List.of("k1", "k2", "v1"), restored.rewriteTargetColumnNames(table));
            restored.registerShadowIndexMeta(table);
            MaterializedIndexMeta meta = table.getIndexMetaByMetaId(restored.getShadowIndexMetaId());
            assertEquals(MaterializedIndexMeta.SyncMvState.NORMAL, syncMvState(meta));
            for (int i = 0; i < original.size(); i++) {
                assertEquals(original.get(i).getDefineExpr().getType(), meta.getSchema().get(i).getDefineExpr().getType());
            }
            assertNotNull(meta.getWhereClause());
            assertEquals(dbId, meta.getDbId());
            assertTrue(meta.getViewDefineSql().contains("avg_union"));
            assertTrue(meta.getOriginStmt().contains("create materialized view"));
            assertEquals(restored.getShadowSortKeyUniqueIds(), meta.getSortKeyUniqueIds());
            MaterializedIndexMeta image = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(meta), MaterializedIndexMeta.class);
            table.getIndexMetaIdToMeta().put(image.getIndexMetaId(), image);
            image = table.resolveSyncMvDefinition(image.getIndexMetaId());
            assertEquals(meta.getWhereClause().getType(), image.getWhereClause().getType());
            table.deleteIndexInfo("mv_range");
        }
    }

    @Test
    public void testSyncComputedSamplingUsesStoredProjectionAndDifferentBaseKey() throws Exception {
        LakeRangeRollupJob job = createSyncJob("select cast(k2 as bigint) + 1 as derived, sum(v1) "
                + "from t_rollup group by cast(k2 as bigint) + 1");
        job.beforeShadowBuild();
        job.setSampler(request -> {
            InternalPartitionScanContext scan = (InternalPartitionScanContext) request.getScanContext();
            assertTrue(scan.sortKeyProjectionIsVerbatim());
            try {
                com.starrocks.sql.plan.ExecPlan plan = UtFrameUtils.getPlanAndFragment(connectContext,
                        "select " + scan.sortKeySourceColumnNames().get(0) + " from t_rollup").second;
                assertEquals(IntegerType.BIGINT, plan.getOutputExprs().get(0).getType());
            } catch (Exception e) {
                throw new AssertionError(e);
            }
            assertTrue(scan.sortKeySourceColumnNames().get(0).toUpperCase().contains("CAST"));
            assertTrue(scan.sortKeySourceColumnNames().get(0).contains("k2"));
            assertFalse(scan.sortKeySourceColumnNames().get(0).contains("k1"));
            return SampleSet.EMPTY;
        });
        List<Tuple> boundaries = Deencapsulation.invoke(job, "planBoundaries", DB_NAME, "t_rollup", "t_rollup",
                table.getPhysicalPartitions().iterator().next().getId(), 1024L, 3);
        assertTrue(boundaries.isEmpty(), "empty/equal/all-filtered historical sample retains full-range fallback");
    }

    @Test
    public void testSyncSamplingNullAndEqualKeysKeepFullRange() throws Exception {
        LakeRangeRollupJob job = createSyncJob("select k2 + 1 as derived, sum(v1) from t_rollup "
                + "where k1 < 0 group by k2 + 1");
        job.beforeShadowBuild();
        com.starrocks.type.Type keyType = job.getShadowSchema().get(0).getType();
        List<Tuple> diverse = new ArrayList<>();
        for (int i = 0; i < 1000; i++) {
            diverse.add(new Tuple(List.of(Variant.of(keyType, Integer.toString(i)))));
        }
        job.setSampler(stubSamplerReturning(diverse));
        List<Tuple> split = Deencapsulation.invoke(job, "planBoundaries", DB_NAME, "t_rollup", "t_rollup",
                table.getPhysicalPartitions().iterator().next().getId(), 1024L, 3);
        assertEquals(2, split.size(), "computed MV keys with diversity must support K > 1");
        for (Tuple value : List.of(new Tuple(List.of(new com.starrocks.catalog.NullVariant(keyType))),
                new Tuple(List.of(Variant.of(keyType, "1"))))) {
            job.setSampler(stubSamplerReturning(java.util.Collections.nCopies(100, value)));
            List<Tuple> boundaries = Deencapsulation.invoke(job, "planBoundaries", DB_NAME, "t_rollup", "t_rollup",
                    table.getPhysicalPartitions().iterator().next().getId(), 1024L, 3);
            assertTrue(boundaries.isEmpty());
        }
    }

    @Test
    public void testSyncReplayPhasesAndActivationWatermarkPreserveSiblings() throws Exception {
        long siblingId = injectNormalSiblingRollup("sibling");
        MaterializedIndexMeta sibling = table.getIndexMetaByMetaId(siblingId);
        LakeRangeRollupJob job = createSyncJob("select k2, count(v1) from t_rollup where k1 > 0 group by k2");
        LakeRangeRollupJob pending = roundTrip(job);
        pending.replay(pending);
        assertNull(table.getIndexMetaByMetaId(job.getShadowIndexMetaId()));
        assertEquals(OlapTable.OlapTableState.ROLLUP, table.getState());
        PhysicalPartition partition = table.getPhysicalPartitions().iterator().next();
        PendingPartitionPlan layout = newPendingPlan(partition);
        job.beforeShadowBuild();
        job.setSampler(stubSamplerReturning(List.of()));
        job.planPartitionShadow(layout, table, DB_NAME);
        job.stateOf(partition.getId()).shadowIndex = layout.shadowIndex;
        job.stateOf(partition.getId()).tabletCount = layout.shadowTabletCount;
        job.stateOf(partition.getId()).boundaries = layout.boundaries;
        job.stateOf(partition.getId()).watershedVersion = partition.getVisibleVersion();
        Deencapsulation.setField(job, "watershedTxnId", 100L);
        for (AlterJobV2.JobState state : List.of(AlterJobV2.JobState.WAITING_TXN, AlterJobV2.JobState.RUNNING)) {
            job.setJobState(state);
            LakeRangeRollupJob restored = roundTrip(job);
            restored.replay(restored);
            assertNotNull(table.getIndexMetaByMetaId(job.getShadowIndexMetaId()).getWhereClause());
            assertTrue(partition.getLatestIndex(job.getShadowIndexMetaId()).visibleForTransaction(100));
            assertFalse(partition.getLatestIndex(job.getShadowIndexMetaId()).visibleForTransaction(99));
            assertEquals(0, table.getIndexMetaByMetaId(job.getShadowIndexMetaId()).getSyncMvRequiredTxnId());
            assertSame(sibling, table.getIndexMetaByMetaId(siblingId));
        }
        job.setRewriteExecutor((context, insert) -> {
            assertEquals(java.util.Map.of(partition.getId(), partition.getVisibleVersion()), context.getScanVersionOverride());
            assertFalse(context.getSessionVariable().isEnableMaterializedViewRewrite());
            assertFalse(context.getSessionVariable().isEnableSyncMaterializedViewRewrite());
            assertEquals(job.getShadowIndexMetaId(), insert.getTargetWriteIndexId());
            try {
                com.starrocks.sql.plan.ExecPlan plan = com.starrocks.sql.StatementPlanner.plan(insert, context);
                com.starrocks.thrift.TOlapTableSchemaParam schema = plan.getFragments().get(0).toThrift().getOutput_sink()
                        .getOlap_table_sink().getSchema();
                assertEquals(1, schema.getIndexesSize());
                assertEquals(job.getShadowIndexMetaId(), schema.getIndexes().get(0).getId());
                assertTrue(schema.getIndexes().get(0).isSetWhere_clause());
                assertTrue(plan.getExplainString(com.starrocks.sql.ast.StatementBase.ExplainLevel.NORMAL)
                        .contains("rollup: t_rollup"));
            } catch (Exception e) {
                throw new AssertionError(e);
            }
            context.getState().setError(com.starrocks.common.FeConstants.BACKEND_NODE_NOT_FOUND_ERROR);
        });
        job.runRunningJob();
        assertEquals(AlterJobV2.JobState.RUNNING, job.getJobState());
        assertEquals(partition.getVisibleVersion(), partition.getMinRetainVersion());
        job.stateOf(partition.getId()).commitVersion = partition.getVisibleVersion() + 1;
        job.setJobState(AlterJobV2.JobState.FINISHED_REWRITING);
        LakeRangeRollupJob reserved = roundTrip(job);
        reserved.replay(reserved);
        assertEquals(0, partition.getMinRetainVersion());
        job.setJobState(AlterJobV2.JobState.FINISHED);
        job.setFinishedTimeMs(System.currentTimeMillis());
        LakeRangeRollupJob finished = roundTrip(job);
        finished.replay(finished);
        assertEquals(100, table.getIndexMetaByMetaId(job.getShadowIndexMetaId()).getSyncMvRequiredTxnId());
        long visible = partition.getVisibleVersion();
        finished.replay(finished);
        assertEquals(visible, partition.getVisibleVersion());
        assertEquals(100, table.getIndexMetaByMetaId(job.getShadowIndexMetaId()).getSyncMvRequiredTxnId());
        assertSame(sibling, table.getIndexMetaByMetaId(siblingId));
        assertNotNull(table.getIndexMetaByMetaId(baseIndexMetaId));
        com.starrocks.lake.LakeTable image = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(table),
                com.starrocks.lake.LakeTable.class);
        image.onReload();
        assertEquals(100, image.getIndexMetaByMetaId(job.getShadowIndexMetaId()).getSyncMvRequiredTxnId());
        assertNotNull(image.getIndexMetaByMetaId(job.getShadowIndexMetaId()).getWhereClause());
        com.starrocks.common.Pair<String, com.starrocks.sql.plan.ExecPlan> direct = UtFrameUtils.getPlanAndFragment(
                connectContext, "select * from mv_range [_SYNC_MV_]");
        assertTrue(direct.second.getExplainString(com.starrocks.sql.ast.StatementBase.ExplainLevel.NORMAL)
                .contains("rollup: mv_range"));
        com.starrocks.common.Pair<String, com.starrocks.sql.plan.ExecPlan> rewritten = UtFrameUtils.getPlanAndFragment(
                connectContext, "select k2, count(v1) from t_rollup where k1 > 0 group by k2");
        assertTrue(rewritten.second.getExplainString(com.starrocks.sql.ast.StatementBase.ExplainLevel.NORMAL)
                .contains("rollup: mv_range"));
        List<List<Comparable>> infos = new ArrayList<>();
        finished.getInfo(infos);
        assertEquals("mv_range", infos.get(0).get(5));
        assertEquals(100L, infos.get(0).get(7));
        assertEquals("FINISHED", infos.get(0).get(8));
        new com.starrocks.utframe.StarRocksAssert(connectContext).dropMaterializedView("mv_range");
        assertNull(table.getIndexMetaByMetaId(job.getShadowIndexMetaId()));
        assertSame(sibling, table.getIndexMetaByMetaId(siblingId));
    }

    @Test
    public void testPlainRollupUnaffected() throws Exception {
        holdRollupHandler();
        mockShadowTabletCreation();
        new StarRocksAssert(connectContext).alterTable("alter table t_rollup add rollup r_plain (k2, k1) order by (k2)");
        MaterializedViewHandler handler = GlobalStateMgr.getCurrentState().getRollupHandler();
        LakeRangeRollupJob job = assertInstanceOf(LakeRangeRollupJob.class,
                handler.getUnfinishedAlterJobV2ByTableId(tableId).get(0));
        handler.clearJobs();
        assertFalse(job.isSyncMaterializedView());

        runToFinished(job);

        MaterializedIndexMeta meta = table.getIndexMetaByMetaId(job.getShadowIndexMetaId());
        assertFalse(meta.isSyncMaterializedView());
        assertNull(meta.getSyncMvStatus());
        assertTrue(meta.isSyncMvUsable());
        assertDoesNotThrow(table::checkSyncMvsWritable);
    }

    @Test
    public void testLegacyJobJson() throws Exception {
        LakeRangeRollupJob job = createSyncJob("select k2, k1 + 1 as x from t_rollup where k1 > 0");
        // A job journaled before the definition record existed carries the old definition object instead.
        JsonObject json = GsonUtils.GSON.toJsonTree(job.copyForPersist(), AlterJobV2.class).getAsJsonObject();
        json.remove("syncMvRecord");
        json.add("syncMvDefinition", GsonUtils.GSON.fromJson("{\"columnExprSql\":{\"mv_x\":\"`k1` + 1\"},"
                + "\"sourceColumnNames\":[\"k2\"],\"whereClauseSql\":\"`k1` > 0\"}", JsonObject.class));
        LakeRangeRollupJob legacy = (LakeRangeRollupJob) GsonUtils.GSON.fromJson(json, AlterJobV2.class);
        assertTrue(legacy.isSyncMaterializedView());
        assertNull(legacy.getSyncMvRecord());

        legacy.beforeShadowBuild();
        legacy.registerShadowIndexMeta(table);

        MaterializedIndexMeta meta = table.getIndexMetaByMetaId(legacy.getShadowIndexMetaId());
        assertEquals(MaterializedIndexMeta.SyncMvState.NORMAL, syncMvState(meta));
        assertNull(meta.getSyncMvRecord());
        assertNotNull(meta.getSchema().get(1).getDefineExpr());
        assertNotNull(meta.getWhereClause());
    }

    @Test
    public void testLiteralOnlyArgumentsResolve() throws Exception {
        OlapTable literalTable = createTable("create table t_literal_args (k1 int, dt datetime, d decimal(18,4), "
                + "s varchar(80)) order by(k1) properties('replication_num' = '1')", "t_literal_args");
        LakeRangeRollupJob job = createSyncJob(literalTable, "select k1, date_trunc('day', dt) as d1, round(d, 2) as r, "
                + "truncate(d, 2) as tr, ST_AsText(ST_GeomFromText(s, 'EPSG:4326')) as g from t_literal_args");
        LakeRangeRollupJob restored = roundTrip(job);

        restored.beforeShadowBuild();
        restored.registerShadowIndexMeta(literalTable);

        MaterializedIndexMeta meta = literalTable.getIndexMetaByMetaId(restored.getShadowIndexMetaId());
        assertEquals(MaterializedIndexMeta.SyncMvState.NORMAL, syncMvState(meta));
        Column truncated = meta.getSchema().stream().filter(column -> column.getName().equals("mv_tr"))
                .findFirst().orElseThrow();
        assertFalse(truncated.getType().isDouble(), truncated.getType().toString());
        assertEquals(truncated.getType(), truncated.getDefineExpr().getType());
    }

    @Test
    public void testUnresolvableJobCancelled() throws Exception {
        LakeRangeRollupJob job = createSyncJob("select k2, k1 + 1 as x from t_rollup");
        // The stored statement no longer gives the derived column the job builds.
        Deencapsulation.setField(job, "syncMvOriginStatement",
                new OriginStatementInfo("create materialized view mv_range as select k2, k1 from t_rollup", 0));

        AlterCancelException failure = assertThrows(AlterCancelException.class, job::beforeShadowBuild);
        assertTrue(failure.getMessage().contains("mv_range"), failure.getMessage());
        assertTrue(failure.getMessage().contains("mv_x"), failure.getMessage());
        assertNull(table.getIndexMetaByMetaId(job.getShadowIndexMetaId()));

        job.run();
        assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
        assertEquals(OlapTable.OlapTableState.NORMAL, table.getState());
        assertNull(table.getIndexMetaByMetaId(job.getShadowIndexMetaId()));
    }

    @Test
    public void testReplayRegistersUnresolvableWithoutThrowing() throws Exception {
        LakeRangeRollupJob job = createSyncJob("select k2, k1 + 1 as x from t_rollup");
        planShadow(job);
        Deencapsulation.setField(job, "syncMvOriginStatement", new OriginStatementInfo(
                "create materialized view mv_range as select k2, missing + 1 as x from t_rollup", 0));
        Deencapsulation.setField(job, "viewDefineSql", null);
        job.setSyncMvRecord(null);
        job.setJobState(AlterJobV2.JobState.WAITING_TXN);
        LakeRangeRollupJob replayed = roundTrip(job);

        assertDoesNotThrow(() -> replayed.replay(replayed));

        MaterializedIndexMeta meta = table.getIndexMetaByMetaId(job.getShadowIndexMetaId());
        assertNotNull(meta);
        assertEquals(MaterializedIndexMeta.SyncMvState.UNRESOLVABLE, syncMvState(meta));
        assertFalse(meta.isSyncMvUsable());
        assertNull(meta.getWhereClause());
    }

    @Test
    public void testSamplerGetsDerivedProjectionBeforeRegistration() throws Exception {
        OlapTable dayTable = createTable("create table t_day (k1 int, dt datetime) order by(k1) "
                + "properties('replication_num' = '1')", "t_day");
        LakeRangeRollupJob pending = roundTrip(createSyncJob(dayTable,
                "select date_trunc('day', dt) as day, k1 from t_day"));
        assertEquals(AlterJobV2.JobState.PENDING, pending.getJobState());
        List<String> projections = new ArrayList<>();
        pending.setSampler(request -> {
            assertNull(dayTable.getIndexMetaByMetaId(pending.getShadowIndexMetaId()));
            projections.addAll(((InternalPartitionScanContext) request.getScanContext()).sortKeySourceColumnNames());
            return SampleSet.EMPTY;
        });

        Deencapsulation.invoke(pending, "planBoundaries", DB_NAME, "t_day", "t_day",
                dayTable.getPhysicalPartitions().iterator().next().getId(), 1024L, 3);

        assertFalse(projections.isEmpty());
        String projection = projections.get(0);
        assertTrue(projection.contains("date_trunc"), projection);
        assertFalse(projection.contains("t_day"), projection);
        assertFalse(projection.contains(DB_NAME), projection);
        assertDoesNotThrow(() -> SqlParser.parseSqlToExpr(projection, SqlModeHelper.MODE_DEFAULT));
        assertNull(dayTable.getIndexMetaByMetaId(pending.getShadowIndexMetaId()));
    }

    @Test
    public void testResumedBackfillUnresolvableCancels() throws Exception {
        LakeRangeRollupJob job = createSyncJob("select k2, k1 + 1 as x from t_rollup where k1 > 0");
        planShadow(job);
        job.setJobState(AlterJobV2.JobState.RUNNING);
        LakeRangeRollupJob resumed = roundTrip(job);
        resumed.replay(resumed);
        long mvId = job.getShadowIndexMetaId();
        assertEquals(MaterializedIndexMeta.SyncMvState.NORMAL, syncMvState(table.getIndexMetaByMetaId(mvId)));
        // The registered definition stops resolving, as after a restart on an FE that analyzes it differently.
        MaterializedIndexMeta meta = table.getIndexMetaByMetaId(mvId);
        meta.setSyncMvRecord(null);
        meta.setViewDefineSql(null);
        meta.setDefineStmt(new OriginStatementInfo(
                "create materialized view mv_range as select k2, missing + 1 as x from t_rollup where k1 > 0", 0));
        table.resolveSyncMvDefinition(mvId);
        resumed.setRewriteExecutor((context, insert) -> {
            throw new AssertionError("an unresolvable synchronous MV must not be backfilled");
        });

        AlterCancelException failure = assertThrows(AlterCancelException.class, resumed::runRunningJob);

        assertTrue(failure.getMessage().contains("mv_range"), failure.getMessage());
        assertFalse(failure.getMessage().contains("missing"), failure.getMessage());
        assertEquals(AlterJobV2.JobState.RUNNING, resumed.getJobState());
    }

    private static MaterializedIndexMeta.SyncMvState syncMvState(MaterializedIndexMeta meta) {
        return meta.getSyncMvStatus() == null ? null : meta.getSyncMvStatus().state();
    }

    private OlapTable createTable(String sql, String name) throws Exception {
        GlobalStateMgr.getCurrentState().getLocalMetastore().createTable(
                (CreateTableStmt) UtFrameUtils.parseStmtWithNewParser(sql, connectContext));
        return (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), name);
    }

    // Plans the shadow index of the first partition as runPendingJob does, without registering it.
    private void planShadow(LakeRangeRollupJob job) throws Exception {
        PhysicalPartition partition = table.getPhysicalPartitions().iterator().next();
        PendingPartitionPlan layout = newPendingPlan(partition);
        job.beforeShadowBuild();
        job.setSampler(stubSamplerReturning(List.of()));
        job.planPartitionShadow(layout, table, DB_NAME);
        job.stateOf(partition.getId()).shadowIndex = layout.shadowIndex;
        job.stateOf(partition.getId()).tabletCount = layout.shadowTabletCount;
        job.stateOf(partition.getId()).boundaries = layout.boundaries;
        job.stateOf(partition.getId()).watershedVersion = partition.getVisibleVersion();
        Deencapsulation.setField(job, "watershedTxnId", 100L);
    }

    private static void holdRollupHandler() {
        new MockUp<MaterializedViewHandler>() {
            @Mock
            protected void runAfterLeaseValid() {
            }
        };
    }

    private static void mockShadowTabletCreation() {
        new MockUp<WarehouseManager>(GlobalStateMgr.getCurrentState().getWarehouseMgr().getClass()) {
            @Mock
            public ComputeNode getComputeNodeAssignedToTablet(ComputeResource computeResource, long tabletId) {
                ComputeNode cn = new ComputeNode(1000L, "127.0.0.1", 9050);
                cn.setAlive(true);
                return cn;
            }
        };
        new MockUp<LakeRollupJob>() {
            @Mock
            public static void sendAgentTaskAndWait(AgentBatchTask batchTask,
                    MarkedCountDownLatch<Long, Long> countDownLatch, long timeoutSeconds) {
            }
        };
    }

    // Runs a PENDING job to FINISHED: the loads before the watershed are reported finished, the rewrite of each
    // partition published, and the publish of the flip to the compute nodes skipped.
    private static void runToFinished(LakeRangeRollupJob job) throws Exception {
        job.setSampler(stubSamplerReturning(List.of()));
        job.runPendingJob();
        assertEquals(AlterJobV2.JobState.WAITING_TXN, job.getJobState());
        new MockUp<LakeRangeRollupJob>() {
            @Mock
            public boolean isPreviousLoadFinished(long dbId, long tableId, long txnId) {
                return true;
            }
        };
        job.runWaitingTxnJob();
        assertEquals(AlterJobV2.JobState.RUNNING, job.getJobState());
        long watershedTxnId = job.getTransactionId().orElseThrow();
        Map<Long, TransactionState> rewriteTxns = new HashMap<>();
        for (long physicalPartitionId : job.getPartitionIdsForTest()) {
            long rewriteTxnId = GlobalStateMgr.getCurrentState().getNextId();
            job.setRewriteTxnIdForTest(physicalPartitionId, rewriteTxnId);
            TransactionState rewriteTxn = new TransactionState(0L, new ArrayList<>(), rewriteTxnId, "rewrite", null,
                    TransactionState.LoadJobSourceType.SHADOW_REWRITE,
                    new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, "127.0.0.1"), 0L, 60_000L);
            rewriteTxn.setTransactionStatus(TransactionStatus.VISIBLE);
            InsertTxnCommitAttachment attachment = new InsertTxnCommitAttachment(0L);
            attachment.setShadowRewriteWatershedTxnId(watershedTxnId);
            attachment.setShadowRewriteAlterVersion(job.getWatershedVersion(physicalPartitionId));
            rewriteTxn.setTxnCommitAttachment(attachment);
            rewriteTxns.put(rewriteTxnId, rewriteTxn);
        }
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public TransactionState getTransactionState(long dbId, long transactionId) {
                return rewriteTxns.get(transactionId);
            }
        };
        job.runRunningJob();
        assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());
        job.setPublishExecutor(publishingJob -> true);
        job.runFinishedRewritingJob();
        assertEquals(AlterJobV2.JobState.FINISHED, job.getJobState());
    }

    private static LakeRangeRollupJob roundTrip(LakeRangeRollupJob job) {
        return (LakeRangeRollupJob) GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(job.copyForPersist()), AlterJobV2.class);
    }

    // ---- helpers ------------------------------------------------------------

    /** Build a minimal job ready for construction assertions. */
    private LakeRangeRollupJob newMinimalJob() {
        long jobId = GlobalStateMgr.getCurrentState().getNextId();
        long shadowIndexMetaId = GlobalStateMgr.getCurrentState().getNextId();
        LakeRangeRollupJob job = new LakeRangeRollupJob(jobId, dbId, tableId, "t_rollup", 3600_000L);
        job.setShadowIndex(shadowIndexMetaId, baseIndexMetaId, "r2", (short) 1);
        return job;
    }

    /** Build a fully-configured job (all persisted fields set). */
    private LakeRangeRollupJob newFullJob() {
        LakeRangeRollupJob job = newMinimalJob();
        List<Column> rollupSchema = new ArrayList<>(table.getSchemaByIndexMetaId(baseIndexMetaId).subList(0, 2));
        job.setRollupSchema(rollupSchema);
        job.setRollupKeysType(KeysType.DUP_KEYS);
        job.setRollupSortKeyColumns(List.of(rollupSchema.get(0)));
        job.setRollupSortKeyIdxes(List.of(0));
        job.setRollupSortKeyUniqueIds(List.of(0));
        return job;
    }

    /**
     * Build an OlapTable whose physical partition holds the rollup index (metaId {@code rollupMetaId})
     * in the given state, so flipNotYetApplied can be driven directly.
     *
     * Uses {@code createRollupIndex} which registers a brand-new meta id (as a real rollup registration
     * would); the index state (SHADOW or NORMAL) is reflected correctly.
     */
    private OlapTable newTableWithShadowRollupIndex(long rollupMetaId, MaterializedIndex.IndexState state) {
        long indexPhysId = GlobalStateMgr.getCurrentState().getNextId();
        MaterializedIndex idx = new MaterializedIndex(indexPhysId, rollupMetaId, state,
                PhysicalPartition.INVALID_SHARD_GROUP_ID);
        // createRollupIndex registers a brand-new meta id and routes to visible or shadow map by state.
        for (PhysicalPartition pp : table.getPhysicalPartitions()) {
            pp.createRollupIndex(idx);
        }
        return table;
    }

    /**
     * Inject a NORMAL sibling rollup {@code name} into {@link #table}: register its meta + a NORMAL
     * {@link MaterializedIndex} in every physical partition (mirrors a rollup already promoted by a
     * prior finished job). Returns the sibling's meta id.
     */
    private long injectNormalSiblingRollup(String name) {
        long metaId = GlobalStateMgr.getCurrentState().getNextId();
        List<Column> schema = new ArrayList<>(table.getSchemaByIndexMetaId(baseIndexMetaId).subList(0, 2));
        table.setIndexMeta(metaId, name, schema, 0, 0, (short) 1,
                TStorageType.COLUMN, KeysType.DUP_KEYS, null, List.of(0, 1));
        for (PhysicalPartition pp : table.getPhysicalPartitions()) {
            long physId = GlobalStateMgr.getCurrentState().getNextId();
            pp.createRollupIndex(new MaterializedIndex(physId, metaId,
                    MaterializedIndex.IndexState.NORMAL, PhysicalPartition.INVALID_SHARD_GROUP_ID));
        }
        return metaId;
    }

    // ---- Step 1 / Step 4: construction test ---------------------------------

    @Test
    public void testConstructionAndJobTableState() {
        LakeRangeRollupJob job = new LakeRangeRollupJob(10L, dbId, tableId, "t", 3600_000L);
        job.setShadowIndex(2000L, baseIndexMetaId, "r2", (short) 1);
        assertEquals(AlterJobV2.JobType.ROLLUP, job.getType());
        assertEquals(OlapTable.OlapTableState.ROLLUP, job.jobTableState());
        assertEquals(2000L, job.getShadowIndexMetaId());
    }

    // ---- Step 5 / Step 6: flipNotYetApplied tests ---------------------------

    @Test
    public void testFlipNotYetAppliedTrueWhenShadow() {
        OlapTable t = newTableWithShadowRollupIndex(2000L, MaterializedIndex.IndexState.SHADOW);
        LakeRangeRollupJob job = new LakeRangeRollupJob(10L, dbId, tableId, "t", 3600_000L);
        job.setShadowIndex(2000L, baseIndexMetaId, "r2", (short) 1);
        assertTrue(job.flipNotYetApplied(t));
    }

    @Test
    public void testFlipNotYetAppliedFalseWhenNormal() {
        OlapTable t = newTableWithShadowRollupIndex(2000L, MaterializedIndex.IndexState.NORMAL);
        LakeRangeRollupJob job = new LakeRangeRollupJob(10L, dbId, tableId, "t", 3600_000L);
        job.setShadowIndex(2000L, baseIndexMetaId, "r2", (short) 1);
        assertFalse(job.flipNotYetApplied(t));
    }

    @Test
    public void testFlipNotYetAppliedTrueWhenShadowAbsent() {
        // No rollup index added to any partition -> absent -> not yet applied (treat as not-flipped so
        // visualiseShadowIndex re-runs and fails loudly via Preconditions.checkNotNull instead of silently
        // dropping the rollup).
        LakeRangeRollupJob job = new LakeRangeRollupJob(10L, dbId, tableId, "t", 3600_000L);
        job.setShadowIndex(9999L, baseIndexMetaId, "r_absent", (short) 1);
        assertTrue(job.flipNotYetApplied(table));
    }

    // ---- getInfo size test --------------------------------------------------

    @Test
    public void testGetInfoSizeMatchesRollupProcDirTitleNames() {
        LakeRangeRollupJob job = newMinimalJob();
        List<List<Comparable>> infos = new ArrayList<>();
        // getInfo is protected, but this test is in the same package so it is callable directly.
        job.getInfo(infos);
        assertEquals(1, infos.size());
        assertEquals(RollupProcDir.TITLE_NAMES.size(), infos.get(0).size(),
                "getInfo row must have exactly " + RollupProcDir.TITLE_NAMES.size() + " columns");
    }

    // ---- copyForPersist / replay tests --------------------------------------

    @Test
    public void testCopyForPersistIsDeepCopy() {
        LakeRangeRollupJob job = newFullJob();
        AlterJobV2 copy = job.copyForPersist();
        assertNotSame(job, copy);
        assertInstanceOf(LakeRangeRollupJob.class, copy);
        assertEquals(job.getShadowIndexMetaId(), ((LakeRangeRollupJob) copy).getShadowIndexMetaId());
    }

    @Test
    public void testGsonRoundTripPreservesSubtypeAndFields() {
        LakeRangeRollupJob job = newFullJob();
        AlterJobV2 copy = job.copyForPersist();
        String text = GsonUtils.GSON.toJson(copy);
        assertTrue(text.contains("\"clazz\""), "serialized text must carry the clazz discriminator");
        assertTrue(text.contains("LakeRangeRollupJob"),
                "serialized text must carry the LakeRangeRollupJob label");
        AlterJobV2 restored = GsonUtils.GSON.fromJson(text, AlterJobV2.class);
        assertInstanceOf(LakeRangeRollupJob.class, restored);
        LakeRangeRollupJob restoredJob = (LakeRangeRollupJob) restored;
        assertEquals(job.getJobId(), restoredJob.getJobId());
        assertEquals(job.getShadowIndexMetaId(), restoredJob.getShadowIndexMetaId());
    }

    @Test
    public void testReplayTransfersFields() {
        LakeRangeRollupJob source = newFullJob();
        String text = GsonUtils.GSON.toJson(source.copyForPersist());
        LakeRangeRollupJob replayed = (LakeRangeRollupJob) GsonUtils.GSON.fromJson(text, AlterJobV2.class);
        LakeRangeRollupJob target = (LakeRangeRollupJob) GsonUtils.GSON.fromJson(text, AlterJobV2.class);
        target.replay(replayed);
        assertEquals(source.getShadowIndexMetaId(), target.getShadowIndexMetaId());
        assertEquals(AlterJobV2.JobType.ROLLUP, target.getType());
    }

    @Test
    public void testRunningRewriteCompletionCopyGsonReplaySkipsEvictedTxn() throws Exception {
        List<Column> schema = table.getSchemaByIndexMetaId(baseIndexMetaId);
        LakeRangeRollupJob source = newConfiguredRollupJobWithReservedCommit(List.of(schema.get(1), schema.get(0)));
        source.setJobState(AlterJobV2.JobState.RUNNING);
        source.watershedTxnId = 555060L;
        PhysicalPartition partition = table.getPhysicalPartitions().iterator().next();
        long id = partition.getId();
        LakeOnlineRewriteJobBase.PartitionRewriteState state = source.stateOf(id);
        state.shadowIndex = partition.getLatestIndex(source.getShadowIndexMetaId());
        state.watershedVersion = 1L;
        state.rewriteTxnId = 555061L;
        state.sourceEmpty = true;
        state.rewriteFinished = true;
        LakeRangeRollupJob copied = (LakeRangeRollupJob) source.copyForPersist();
        String json = GsonUtils.GSON.toJson(copied, AlterJobV2.class);
        LakeRangeRollupJob replayed = (LakeRangeRollupJob) GsonUtils.GSON.fromJson(json, AlterJobV2.class);
        LakeRangeRollupJob target = (LakeRangeRollupJob) GsonUtils.GSON.fromJson(json, AlterJobV2.class);
        target.partitionStates.get(id).rewriteFinished = false;
        target.partitionStates.get(id).sourceEmpty = null;
        target.replay(replayed);
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public TransactionState getTransactionState(long dbId, long txnId) {
                return null;
            }
        };
        new MockUp<EditLog>() {
            @Mock
            public void logAlterJob(AlterJobV2 entry, WALApplier applier) {
                applier.apply(entry);
            }
        };
        for (LakeRangeRollupJob restored : List.of(copied, target)) {
            restored.setRewriteExecutor((context, stmt) -> {
                throw new AssertionError("a persisted completed rollup must not execute again");
            });
            restored.runRunningJob();
            assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, restored.getJobState());
            assertEquals(555061L, restored.getRewriteTxnId(id).longValue());
            assertEquals(Boolean.TRUE, restored.getSourceEmpty(id));
        }
    }

    // ---- getRollupIndexName test --------------------------------------------

    @Test
    public void testGetRollupIndexName() {
        LakeRangeRollupJob job = new LakeRangeRollupJob(1L, dbId, tableId, "t", 3600_000L);
        job.setShadowIndex(500L, baseIndexMetaId, "my_rollup", (short) 1);
        assertEquals("my_rollup", job.getRollupIndexName());
    }

    // ---- planPartitionShadow + registerShadowIndexMeta helpers ------------------

    /**
     * Build a job configured with the given rollup sort-key column list (a reordering of base columns).
     * Uses schema columns k1(idx=0) and k2(idx=1) from the base index. The supplied rollupSortKeyColumns
     * list determines which column is the primary sort key; rollupSortKeyIdxes are positional indexes into
     * the rollup schema.
     */
    private LakeRangeRollupJob newConfiguredRollupJob(List<Column> rollupSortKeyColumns) {
        long jobId = GlobalStateMgr.getCurrentState().getNextId();
        long shadowIndexMetaId = GlobalStateMgr.getCurrentState().getNextId();
        LakeRangeRollupJob job = new LakeRangeRollupJob(jobId, dbId, tableId, table.getName(), 3600_000L);
        List<Column> baseSchema = table.getSchemaByIndexMetaId(baseIndexMetaId);
        // Rollup schema = k1, k2 (first two columns of base).
        List<Column> rollupSchema = new ArrayList<>(baseSchema.subList(0, 2));
        job.setRollupSchema(rollupSchema);
        job.setRollupKeysType(KeysType.DUP_KEYS);
        job.setRollupSortKeyColumns(rollupSortKeyColumns);
        // Sort key idxes: position of each sort-key column in rollupSchema.
        List<Integer> sortKeyIdxes = rollupSortKeyColumns.stream()
                .map(c -> {
                    for (int i = 0; i < rollupSchema.size(); i++) {
                        if (rollupSchema.get(i).getName().equals(c.getName())) {
                            return i;
                        }
                    }
                    throw new IllegalArgumentException("sort-key column not in rollup schema: " + c.getName());
                })
                .collect(java.util.stream.Collectors.toList());
        job.setRollupSortKeyIdxes(sortKeyIdxes);
        job.setRollupSortKeyUniqueIds(sortKeyIdxes); // use same values as unique ids for tests
        job.setShadowIndex(shadowIndexMetaId, baseIndexMetaId, "r_rollup", (short) 2);
        return job;
    }

    /** A stub sampler returning a diverse sample over the given columns; drives boundary planning. */
    private static Sampler stubSamplerReturning(List<Tuple> tuples) {
        return request -> tuples.isEmpty()
                ? SampleSet.EMPTY
                : new SampleSet(tuples, new Estimates(1024L, tuples.size()));
    }

    /** Build a diverse sorted sample of (c0, c1) tuples over two integer columns. */
    private static List<Tuple> sampleOver(Column c0, Column c1) {
        List<Tuple> sample = new ArrayList<>();
        for (int i = 0; i < 1000; i++) {
            sample.add(new Tuple(List.of(
                    Variant.of(IntegerType.INT, Integer.toString(i)),
                    Variant.of(IntegerType.INT, Integer.toString(i)))));
        }
        return sample;
    }

    /** Create a PendingPartitionPlan for the first physical partition of the test table. */
    private PendingPartitionPlan newPendingPlan(PhysicalPartition physicalPartition) {
        MaterializedIndex baseIndex = physicalPartition.getLatestIndex(baseIndexMetaId);
        return new PendingPartitionPlan(
                physicalPartition.getId(),
                baseIndex,
                baseIndex.getShardGroupId(),
                table.getPartition(physicalPartition.getParentId()).getName(),
                baseIndex.getDataSize(),
                table.getName(),
                physicalPartition);
    }

    // ---- planPartitionShadow test (Task 3 Step 1 / Step 2 / Step 4) -------------

    @Test
    public void testZeroTargetPreservesSingleTabletWithoutSampling() throws Exception {
        long oldTargetSize = Config.tablet_reshard_target_size;
        try {
            Config.tablet_reshard_target_size = 0;
            LakeRangeRollupJob job = newConfiguredRollupJob(
                    List.of(table.getSchemaByIndexMetaId(baseIndexMetaId).get(0)));
            job.setSampler(request -> {
                throw new AssertionError("K=1 must bypass sampling");
            });
            PhysicalPartition partition = table.getPhysicalPartitions().iterator().next();
            PendingPartitionPlan plan = newPendingPlan(partition);

            job.planPartitionShadow(plan, table, DB_NAME);

            assertEquals(1, plan.shadowTabletCount);
            assertTrue(plan.boundaries.isEmpty());
            assertEquals(1, plan.shadowIndex.getTablets().size());
            assertTrue(plan.shadowIndex.getTablets().get(0).getRange().getRange().isAll());
        } finally {
            Config.tablet_reshard_target_size = oldTargetSize;
        }
    }

    @Test
    public void testZeroTargetPreservesMultipleLatestIndexTablets() throws Exception {
        long oldTargetSize = Config.tablet_reshard_target_size;
        try {
            Config.tablet_reshard_target_size = 0;
            PhysicalPartition partition = table.getPhysicalPartitions().iterator().next();
            MaterializedIndex baseIndex = partition.getLatestIndex(baseIndexMetaId);
            baseIndex.addTablet(new LakeTablet(GlobalStateMgr.getCurrentState().getNextId()), null, false);
            baseIndex.addTablet(new LakeTablet(GlobalStateMgr.getCurrentState().getNextId()), null, false);
            List<Column> baseSchema = table.getSchemaByIndexMetaId(baseIndexMetaId);
            LakeRangeRollupJob job = newConfiguredRollupJob(List.of(baseSchema.get(1), baseSchema.get(0)));
            job.setSampler(stubSamplerReturning(sampleOver(baseSchema.get(1), baseSchema.get(0))));
            PendingPartitionPlan plan = newPendingPlan(partition);

            job.planPartitionShadow(plan, table, DB_NAME);

            assertEquals(3, plan.shadowTabletCount);
            assertEquals(2, plan.boundaries.size());
            assertEquals(3, plan.shadowIndex.getTablets().size());
        } finally {
            Config.tablet_reshard_target_size = oldTargetSize;
        }
    }

    @Test
    public void testPlanPartitionShadowBuildsKTabletShadowByRollupSortKey() throws Exception {
        List<Column> baseSchema = table.getSchemaByIndexMetaId(baseIndexMetaId);
        // Sort key for the rollup is (k2, k1) — reordered relative to the base.
        Column colK1 = baseSchema.get(0);
        Column colK2 = baseSchema.get(1);
        LakeRangeRollupJob job = newConfiguredRollupJob(List.of(colK2, colK1));
        job.setSampler(stubSamplerReturning(sampleOver(colK2, colK1)));
        PhysicalPartition physicalPartition0 = table.getPhysicalPartitions().iterator().next();
        PendingPartitionPlan plan = newPendingPlan(physicalPartition0);
        job.planPartitionShadow(plan, table, DB_NAME);
        assertNotNull(plan.shadowIndex);
        assertEquals(plan.shadowTabletCount, plan.shadowIndex.getTablets().size());
        assertTrue(plan.shadowTabletCount >= 1);
        for (Tablet t : plan.shadowIndex.getTablets()) {
            assertNotNull(t.getRange());
        }
    }

    /**
     * The rollup shadow tablets must be created with a CreateReplicaTask carrying the ROLLUP's OWN tablet
     * schema (its single-column sort key), NOT the base index's schema (whose sort key is (k1, k2), arity
     * 2). Without this the compute node lazily materializes the rollup tablet's version-1 metadata from
     * the base index's shared initial-metadata template and reads the base sort-key arity, which breaks the
     * reshard/pre-split boundary validation.
     */
    @Test
    public void testCreateShadowTabletMetadataEmitsRollupSchema() throws Exception {
        // Resolve every rollup shadow tablet to a single alive compute node.
        new MockUp<WarehouseManager>() {
            @Mock
            public ComputeNode getComputeNodeAssignedToTablet(ComputeResource computeResource, long tabletId) {
                ComputeNode cn = new ComputeNode(1000L, "127.0.0.1", 9050);
                cn.setAlive(true);
                return cn;
            }
        };

        // Configure a non-default compression level so the create task must carry it through, not level 0.
        table.setCompressionLevel(7);
        // A flat-json config so the create task must carry it through (the per-tablet metadata replaces
        // the shared base template that would otherwise have supplied it).
        table.setFlatJsonConfig(new FlatJsonConfig(true, 0.5, 0.5, 100));

        List<Column> baseSchema = table.getSchemaByIndexMetaId(baseIndexMetaId);
        Column colK1 = baseSchema.get(0);
        // Rollup sort key is the single column k1 (arity 1), narrower than the base's (k1, k2) (arity 2).
        LakeRangeRollupJob job = newConfiguredRollupJob(List.of(colK1));
        // Empty sample -> a single full-range shadow tablet (K=1); enough to assert the emitted schema.
        job.setSampler(stubSamplerReturning(List.of()));

        PhysicalPartition physicalPartition = table.getPhysicalPartitions().iterator().next();
        PendingPartitionPlan plan = newPendingPlan(physicalPartition);
        job.planPartitionShadow(plan, table, DB_NAME);
        assertNotNull(plan.shadowIndex);
        assertTrue(plan.shadowIndex.getTablets().size() >= 1);

        MarkedCountDownLatch<Long, Long> latch =
                new MarkedCountDownLatch<>(plan.shadowIndex.getTablets().size());
        AgentBatchTask batchTask = job.buildShadowTabletCreateTasks(table, List.of(plan), latch);

        List<AgentTask> tasks = batchTask.getAllTasks();
        assertEquals(plan.shadowIndex.getTablets().size(), tasks.size(),
                "one CreateReplicaTask per rollup shadow tablet");
        List<Integer> baseSortKeyIdxes = table.getIndexMetaByMetaId(baseIndexMetaId).getSortKeyIdxes();
        assertEquals(2, baseSortKeyIdxes.size(), "base index sort key must be (k1, k2), arity 2");

        for (AgentTask agentTask : tasks) {
            assertInstanceOf(CreateReplicaTask.class, agentTask);
            TCreateTabletReq req = ((CreateReplicaTask) agentTask).toThrift();
            // The emitted tablet schema is the rollup's own: single-column sort key [0], NOT the base's.
            assertEquals(List.of(0), req.getTablet_schema().getSort_key_idxes(),
                    "rollup shadow tablet must carry the rollup's own sort-key indexes, not the base's");
            assertEquals(job.getShadowIndexMetaId(), req.getTablet_schema().getId(),
                    "tablet schema id must be the rollup shadow index meta id");
            // Per-tablet version-1 metadata (optimization off) so the base's shared template is not used.
            assertFalse(req.isEnable_tablet_creation_optimization(),
                    "tablet-creation optimization must be off so per-tablet metadata is written");
            // The compute node overwrites the schema's compression level with this request field, so it must
            // carry the table's configured level (7), not the builder default (0).
            assertEquals(7, req.getCompression_level(),
                    "create task must carry the table's configured compression level, not the default");
            // The per-tablet metadata replaces the shared base template, so it must carry the table's
            // flat-json config; without it a flat-json-enabled table's shadow tablets lose the derivation.
            assertTrue(req.isSetFlat_json_config(),
                    "create task must carry the table's flat-json config");
            assertTrue(req.getFlat_json_config().isFlat_json_enable(),
                    "flat-json config must reflect the table's enabled setting");
        }
    }

    @Test
    public void testCreateShadowTabletMetadataSkipsWhenNoShadowTablets() {
        Column colK1 = table.getSchemaByIndexMetaId(baseIndexMetaId).get(0);
        LakeRangeRollupJob job = newConfiguredRollupJob(List.of(colK1));
        PhysicalPartition physicalPartition = table.getPhysicalPartitions().iterator().next();
        // A plan whose shadow index was never built contributes no tablets, so the method returns early
        // without acquiring the database lock or sending any create task.
        PendingPartitionPlan plan = newPendingPlan(physicalPartition);
        assertNull(plan.shadowIndex);
        assertDoesNotThrow(() -> job.createShadowTabletMetadata(List.of(plan)));
    }

    @Test
    public void testBuildShadowTabletCreateTasksThrowsWithoutComputeNode() throws Exception {
        // No alive compute node for the shadow tablet -> resolution throws, and the job aborts the alter.
        // Control the fixture's concrete warehouse manager.
        new MockUp<WarehouseManager>(GlobalStateMgr.getCurrentState().getWarehouseMgr().getClass()) {
            @Mock
            public ComputeNode getComputeNodeAssignedToTablet(ComputeResource computeResource, long tabletId) {
                throw ErrorReportException.report(ErrorCode.ERR_NO_NODES_IN_WAREHOUSE, tabletId);
            }
        };

        Column colK1 = table.getSchemaByIndexMetaId(baseIndexMetaId).get(0);
        LakeRangeRollupJob job = newConfiguredRollupJob(List.of(colK1));
        // Empty sample -> a single full-range shadow tablet; planning does not resolve per-tablet nodes.
        job.setSampler(stubSamplerReturning(List.of()));

        PhysicalPartition physicalPartition = table.getPhysicalPartitions().iterator().next();
        PendingPartitionPlan plan = newPendingPlan(physicalPartition);
        job.planPartitionShadow(plan, table, DB_NAME);
        assertNotNull(plan.shadowIndex);

        MarkedCountDownLatch<Long, Long> latch =
                new MarkedCountDownLatch<>(plan.shadowIndex.getTablets().size());
        AlterCancelException ex = assertThrows(AlterCancelException.class,
                () -> job.buildShadowTabletCreateTasks(table, List.of(plan), latch));
        assertTrue(ex.getMessage().contains("no alive compute node"),
                "abort message must name the missing compute node, was: " + ex.getMessage());
    }

    /**
     * Build a fully-configured rollup job, register its shadow index meta on the table, add the rollup
     * shadow MaterializedIndex to each physical partition (via {@code createRollupIndex}), and seed a
     * {@code commitVersion = visibleVersion + 1} in {@code partitionStates} so
     * {@code visualiseShadowIndex} can be called directly without driving the full state machine.
     */
    private LakeRangeRollupJob newConfiguredRollupJobWithReservedCommit(List<Column> rollupSortKeyColumns) {
        LakeRangeRollupJob job = newConfiguredRollupJob(rollupSortKeyColumns);
        job.registerShadowIndexMeta(table);

        long shadowMetaId = job.getShadowIndexMetaId();
        for (PhysicalPartition pp : table.getPhysicalPartitions()) {
            long physId = GlobalStateMgr.getCurrentState().getNextId();
            MaterializedIndex shadowIdx = new MaterializedIndex(physId, shadowMetaId,
                    MaterializedIndex.IndexState.SHADOW, PhysicalPartition.INVALID_SHARD_GROUP_ID);
            pp.createRollupIndex(shadowIdx);
            // Reserve commitVersion = visibleVersion + 1 so visualiseShadowIndex's precondition holds.
            job.stateOf(pp.getId()).commitVersion = pp.getVisibleVersion() + 1;
        }
        return job;
    }

    // ---- registerShadowIndexMeta test (Task 3 Step 5 / Step 6 / Step 7 / Step 8) ---

    @Test
    public void testRegisterShadowIndexMetaRegistersRollupMetaWithoutTouchingBase() {
        List<Column> baseSchema = table.getSchemaByIndexMetaId(baseIndexMetaId);
        Column colK1 = baseSchema.get(0);
        Column colK2 = baseSchema.get(1);
        LakeRangeRollupJob job = newConfiguredRollupJob(List.of(colK2, colK1));
        MaterializedIndexMeta baseBefore = table.getIndexMetaByMetaId(baseIndexMetaId);
        job.registerShadowIndexMeta(table);
        MaterializedIndexMeta rollupMeta = table.getIndexMetaByMetaId(job.getShadowIndexMetaId());
        assertNotNull(rollupMeta);
        assertEquals(KeysType.DUP_KEYS, rollupMeta.getKeysType());
        // Sort key idxes: colK2 is at position 1 in rollup schema (k1,k2), colK1 is at 0.
        assertEquals(List.of(1, 0), rollupMeta.getSortKeyIdxes());
        // base index meta must be untouched (identity check).
        assertSame(baseBefore, table.getIndexMetaByMetaId(baseIndexMetaId));
    }

    // ---- visualiseShadowIndex tests (Task 4) ----------------------------------------

    @Test
    public void testVisualiseShadowIndexAddsRollupAndKeepsBase() {
        List<Column> baseSchema = table.getSchemaByIndexMetaId(baseIndexMetaId);
        Column colK1 = baseSchema.get(0);
        Column colK2 = baseSchema.get(1);
        LakeRangeRollupJob job = newConfiguredRollupJobWithReservedCommit(List.of(colK2, colK1));
        long baseMetaBefore = table.getBaseIndexMetaId();

        job.visualiseShadowIndex(table);

        // Rollup is now visible and NORMAL.
        assertTrue(table.getVisibleIndexMetas().stream()
                        .anyMatch(m -> m.getIndexMetaId() == job.getShadowIndexMetaId()),
                "rollup index must appear in getVisibleIndexMetas after flip");
        // Base index meta untouched.
        assertNotNull(table.getIndexMetaByMetaId(baseIndexMetaId), "base meta must remain after flip");
        assertEquals(baseMetaBefore, table.getBaseIndexMetaId(), "base meta id must not change after flip");
        // Guard flipped: rollup is now NORMAL, no longer SHADOW.
        assertFalse(job.flipNotYetApplied(table), "flipNotYetApplied must return false after the flip");
        assertEquals(OlapTable.OlapTableState.NORMAL, table.getState(), "table state must be NORMAL after flip");
    }

    @Test
    public void testVisualiseShadowIndexInvalidatesPlansBeforeExposingTheRollup() {
        List<Column> baseSchema = table.getSchemaByIndexMetaId(baseIndexMetaId);
        LakeRangeRollupJob job = newConfiguredRollupJobWithReservedCommit(List.of(baseSchema.get(1), baseSchema.get(0)));

        // A lock-free plan reads the versions its table copy recorded and the layout later: the invalidation has to be
        // in place when each rollup index is exposed, not only once the flip is done.
        long beforeFlip = table.lastSchemaUpdateTime.get();
        List<Long> invalidationAtExposure = new ArrayList<>();
        new MockUp<PhysicalPartition>() {
            @Mock
            public boolean visualiseShadowIndex(Invocation invocation, long shadowIndexId, boolean isBaseIndex) {
                invalidationAtExposure.add(table.lastSchemaUpdateTime.get());
                return invocation.proceed(shadowIndexId, isBaseIndex);
            }
        };

        job.visualiseShadowIndex(table);

        assertFalse(invalidationAtExposure.isEmpty(), "the flip exposed no rollup index");
        assertTrue(invalidationAtExposure.stream().allMatch(time -> time > beforeFlip),
                "plans must be invalidated before the rollup index is exposed (before=" + beforeFlip
                        + ", at exposure=" + invalidationAtExposure + ")");
    }

    // ---- AGG rewrite projection test (Task 10 Step 1) ----------------------

    /**
     * Build an AGG range table (base sort key (k1,k2), value v SUM). Configure an AGG
     * {@link LakeRangeRollupJob} whose sort-key-ordered schema is (k2,k1,v) with sort key (k2,k1).
     * Assert the SELECT column names are backquoted (SELECT list), the target column names are raw
     * (base backquotes them once in the INSERT target list), and {@code registerShadowIndexMeta}
     * registers an AGG_KEYS rollup meta with sortKeyIdxes = [0,1] (the (k2,k1) prefix).
     */
    @Test
    public void testAggRollupRewriteProjection() throws Exception {
        // Create an AGG range table in the test DB. AGG_KEYS requires an explicit distribution clause.
        String createAgg = "create table t_agg_rollup (k1 int, k2 int, v bigint sum)\n"
                + "AGGREGATE KEY(k1, k2)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "order by(k1, k2)\n"
                + "properties('replication_num' = '1');";
        CreateTableStmt aggStmt = (CreateTableStmt) UtFrameUtils.parseStmtWithNewParser(createAgg, connectContext);
        GlobalStateMgr.getCurrentState().getLocalMetastore().createTable(aggStmt);
        OlapTable aggTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getFullName(), "t_agg_rollup");
        long aggBaseMetaId = aggTable.getBaseIndexMetaId();
        assertEquals(KeysType.AGG_KEYS, aggTable.getKeysType());

        // Build rollup schema (k2, k1, v) — sort-key order, with v as the AGG column.
        List<Column> aggBaseSchema = aggTable.getSchemaByIndexMetaId(aggBaseMetaId);
        Column colK1 = aggBaseSchema.stream().filter(c -> c.getName().equals("k1")).findFirst().orElseThrow();
        Column colK2 = aggBaseSchema.stream().filter(c -> c.getName().equals("k2")).findFirst().orElseThrow();
        Column colV = aggBaseSchema.stream().filter(c -> c.getName().equals("v")).findFirst().orElseThrow();
        // Rollup schema in sort-key order: k2, k1, v.
        List<Column> rollupSchema = List.of(colK2, colK1, colV);

        long jobId = GlobalStateMgr.getCurrentState().getNextId();
        long shadowMetaId = GlobalStateMgr.getCurrentState().getNextId();
        LakeRangeRollupJob job = new LakeRangeRollupJob(jobId, db.getId(), aggTable.getId(),
                "t_agg_rollup", 3600_000L);
        job.setRollupSchema(rollupSchema);
        job.setRollupKeysType(KeysType.AGG_KEYS);
        // Sort key is (k2, k1) = positions 0,1 in the rollup schema.
        job.setRollupSortKeyColumns(List.of(colK2, colK1));
        job.setRollupSortKeyIdxes(List.of(0, 1));
        job.setRollupSortKeyUniqueIds(List.of(0, 1));
        job.setShadowIndex(shadowMetaId, aggBaseMetaId, "r_agg", (short) 2);

        // Assert rewriteSelectColumnNames returns backquoted SQL names (the SELECT list).
        List<String> selectNames = job.rewriteSelectColumnNames(aggTable);
        assertEquals(List.of(ParseUtil.backquote("k2"), ParseUtil.backquote("k1"), ParseUtil.backquote("v")),
                selectNames,
                "SELECT column names must be backquoted");

        // Assert rewriteTargetColumnNames returns RAW names (base backquotes them in INSERT target list).
        List<String> targetNames = job.rewriteTargetColumnNames(aggTable);
        assertEquals(List.of("k2", "k1", "v"), targetNames,
                "INSERT target column names must be raw (not backquoted)");

        // Verify the select names ARE backquoted and the target names are NOT.
        for (int i = 0; i < selectNames.size(); i++) {
            assertTrue(selectNames.get(i).startsWith("`") && selectNames.get(i).endsWith("`"),
                    "select name must be backquoted: " + selectNames.get(i));
            assertFalse(targetNames.get(i).startsWith("`"),
                    "target name must NOT be backquoted: " + targetNames.get(i));
        }

        // Assert registerShadowIndexMeta registers AGG_KEYS meta with sortKeyIdxes = [0,1].
        job.registerShadowIndexMeta(aggTable);
        MaterializedIndexMeta rollupMeta = aggTable.getIndexMetaByMetaId(shadowMetaId);
        assertNotNull(rollupMeta, "rollup meta must be registered");
        assertEquals(KeysType.AGG_KEYS, rollupMeta.getKeysType(),
                "rollup meta must carry AGG_KEYS");
        assertEquals(List.of(0, 1), rollupMeta.getSortKeyIdxes(),
                "rollup sort key idxes must be [0,1] (the (k2,k1) prefix)");
        // Base must be untouched.
        assertNotNull(aggTable.getIndexMetaByMetaId(aggBaseMetaId), "base meta must remain after rollup registration");
        assertEquals(KeysType.AGG_KEYS, aggTable.getIndexMetaByMetaId(aggBaseMetaId).getKeysType(),
                "base keys type must remain AGG_KEYS");
    }

    /**
     * Drive the FINISHED replay path twice to assert idempotency. The first replay applies the flip;
     * the second is a no-op because {@code flipNotYetApplied} returns false.
     */
    @Test
    public void testVisualiseShadowIndexReplayIsIdempotent() {
        List<Column> baseSchema = table.getSchemaByIndexMetaId(baseIndexMetaId);
        Column colK1 = baseSchema.get(0);
        Column colK2 = baseSchema.get(1);

        // Pre-existing NORMAL sibling rollup r1 — must survive the additive flip/replay of r2.
        long r1MetaId = injectNormalSiblingRollup("r1");
        MaterializedIndexMeta r1MetaBefore = table.getIndexMetaByMetaId(r1MetaId);
        assertNotNull(r1MetaBefore, "sibling r1 meta must exist before replay");

        // Build a rollup job with the shadow in SHADOW state and a reserved commitVersion.
        LakeRangeRollupJob job = newConfiguredRollupJobWithReservedCommit(List.of(colK2, colK1));

        PhysicalPartition physicalPartition = table.getPhysicalPartitions().iterator().next();
        long visibleBeforeFlip = physicalPartition.getVisibleVersion();

        // Add shadow tablets to the inverted index (as the live job would have done in WAITING_TXN).
        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        MaterializedIndex shadowIdx = physicalPartition.getLatestIndex(job.getShadowIndexMetaId());
        assertNotNull(shadowIdx, "shadow index must be present before replay");
        for (Tablet t : shadowIdx.getTablets()) {
            invertedIndex.addTablet(t.getId(),
                    new TabletMeta(dbId, tableId, physicalPartition.getId(),
                            shadowIdx.getId(), com.starrocks.thrift.TStorageMedium.HDD, true));
        }

        // Relabel as FINISHED with a finishedTimeMs so the replay branch calls visualiseShadowIndex.
        job.setJobState(AlterJobV2.JobState.FINISHED);
        job.setFinishedTimeMs(System.currentTimeMillis());
        AlterJobV2 persistCopy = job.copyForPersist();
        String text = GsonUtils.GSON.toJson(persistCopy);

        LakeRangeRollupJob replayed = (LakeRangeRollupJob) GsonUtils.GSON.fromJson(text, AlterJobV2.class);
        LakeRangeRollupJob inMemory = (LakeRangeRollupJob) GsonUtils.GSON.fromJson(text, AlterJobV2.class);

        // First replay: the flip is applied.
        assertDoesNotThrow(() -> inMemory.replay(replayed), "first replay must not throw");
        assertEquals(OlapTable.OlapTableState.NORMAL, table.getState());
        assertFalse(inMemory.flipNotYetApplied(table), "after first replay flipNotYetApplied must be false");
        assertEquals(visibleBeforeFlip + 1, physicalPartition.getVisibleVersion(),
                "first replay must advance visibleVersion by one");

        // Sibling r1 untouched by the first replay's flip.
        assertSame(r1MetaBefore, table.getIndexMetaByMetaId(r1MetaId),
                "sibling r1 meta must be untouched (identity) after the first replay");
        for (PhysicalPartition pp : table.getPhysicalPartitions()) {
            MaterializedIndex r1Idx = pp.getLatestIndex(r1MetaId);
            assertNotNull(r1Idx, "sibling r1 physical index must remain after first replay");
            assertEquals(MaterializedIndex.IndexState.NORMAL, r1Idx.getState(),
                    "sibling r1 physical index must stay NORMAL after first replay");
        }

        // Second replay: flipNotYetApplied is false -> the flip is skipped, no version double-bump.
        assertDoesNotThrow(() -> inMemory.replay(replayed), "second replay must not throw");
        assertEquals(visibleBeforeFlip + 1, physicalPartition.getVisibleVersion(),
                "second replay must not advance visibleVersion again");
        assertEquals(OlapTable.OlapTableState.NORMAL, table.getState());

        // Sibling r1 still intact after the idempotent second replay.
        assertSame(r1MetaBefore, table.getIndexMetaByMetaId(r1MetaId),
                "sibling r1 meta must still be intact after the second replay");
        for (PhysicalPartition pp : table.getPhysicalPartitions()) {
            MaterializedIndex r1Idx = pp.getLatestIndex(r1MetaId);
            assertNotNull(r1Idx, "sibling r1 physical index must remain after second replay");
            assertEquals(MaterializedIndex.IndexState.NORMAL, r1Idx.getState(),
                    "sibling r1 physical index must stay NORMAL after second replay");
        }
    }

    /**
     * Cancelling a rollup whose SHADOW index is actually installed removes ONLY that rollup's shadow
     * (meta + per-partition indexes) and leaves a pre-existing NORMAL sibling rollup r1 and the base
     * untouched. Exercises removeShadowIndexOnCancel's per-meta-id cleanup with a sibling present.
     */
    @Test
    public void testCancelRemovesShadowKeepsSiblingRollup() {
        // Inject NORMAL sibling r1.
        long r1MetaId = injectNormalSiblingRollup("r1");
        MaterializedIndexMeta r1MetaBefore = table.getIndexMetaByMetaId(r1MetaId);

        // Build r2 with its SHADOW index actually installed (meta + per-partition SHADOW indexes).
        List<Column> baseSchema = table.getSchemaByIndexMetaId(baseIndexMetaId);
        LakeRangeRollupJob job = newConfiguredRollupJobWithReservedCommit(
                List.of(baseSchema.get(1), baseSchema.get(0)));
        long r2MetaId = job.getShadowIndexMetaId();
        assertNotNull(table.getIndexMetaByMetaId(r2MetaId), "r2 shadow meta must be installed before cancel");
        for (PhysicalPartition pp : table.getPhysicalPartitions()) {
            assertNotNull(pp.getLatestIndex(r2MetaId), "r2 shadow physical index must be installed before cancel");
        }

        // Cancel r2 (drives removeShadowIndexOnCancel under the edit-log applier).
        assertTrue(job.cancelImpl("test cancel"), "cancel must succeed for an installed SHADOW rollup job");

        // r2 shadow fully removed.
        assertNull(table.getIndexMetaByMetaId(r2MetaId), "r2 shadow meta must be removed after cancel");
        for (PhysicalPartition pp : table.getPhysicalPartitions()) {
            assertNull(pp.getLatestIndex(r2MetaId), "r2 shadow physical index must be removed after cancel");
        }
        // Sibling r1 + base intact.
        assertSame(r1MetaBefore, table.getIndexMetaByMetaId(r1MetaId), "sibling r1 meta must survive r2 cancel");
        for (PhysicalPartition pp : table.getPhysicalPartitions()) {
            MaterializedIndex r1Idx = pp.getLatestIndex(r1MetaId);
            assertNotNull(r1Idx, "sibling r1 physical index must survive r2 cancel");
            assertEquals(MaterializedIndex.IndexState.NORMAL, r1Idx.getState(), "sibling r1 must stay NORMAL");
        }
        assertNotNull(table.getIndexMetaByMetaId(baseIndexMetaId), "base meta must survive r2 cancel");
    }

    // ---- pruning the per-partition state of a done job ----------------------------------------

    /**
     * Each replay of a FINISHED entry, the first one and a repeated one, leaves the job kept by the handler without
     * its partition states, while the flip itself runs once.
     */
    @Test
    public void testReplayPrunesFinishedJob() {
        List<Column> baseSchema = table.getSchemaByIndexMetaId(baseIndexMetaId);
        LakeRangeRollupJob job = newConfiguredRollupJobWithReservedCommit(
                List.of(baseSchema.get(1), baseSchema.get(0)));
        job.setJobState(AlterJobV2.JobState.FINISHED);
        job.setFinishedTimeMs(System.currentTimeMillis());
        String text = GsonUtils.GSON.toJson(job.copyForPersist());
        PhysicalPartition physicalPartition = table.getPhysicalPartitions().iterator().next();
        long visibleBeforeFlip = physicalPartition.getVisibleVersion();
        MaterializedViewHandler followerHandler = new MaterializedViewHandler();

        for (int i = 0; i < 2; i++) {
            // An independently deserialized copy of the entry each time, as a follower may replay it twice.
            LakeRangeRollupJob entry = (LakeRangeRollupJob) GsonUtils.GSON.fromJson(text, AlterJobV2.class);
            assertFalse(entry.partitionStates.isEmpty());
            followerHandler.replayAlterJobV2(entry);

            LakeRangeRollupJob retained = (LakeRangeRollupJob) followerHandler.getAlterJobsV2().get(job.getJobId());
            assertEquals(AlterJobV2.JobState.FINISHED, retained.getJobState());
            assertTrue(retained.partitionStates.isEmpty());
            assertFalse(retained.flipNotYetApplied(table));
            assertEquals(visibleBeforeFlip + 1, physicalPartition.getVisibleVersion());
        }
    }
}
