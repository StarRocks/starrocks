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

package com.starrocks.statistic;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.Table;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.QueryState;
import com.starrocks.qe.SimpleExecutor;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.Analyzer;
import com.starrocks.sql.ast.AnalyzeStmt;
import com.starrocks.sql.ast.DropHistogramStmt;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.sql.plan.ConnectorPlanTestBase;
import com.starrocks.sql.plan.PlanTestBase;
import com.starrocks.thrift.TResultBatch;
import com.starrocks.thrift.TStatisticData;
import com.starrocks.type.IntegerType;
import com.starrocks.type.StringType;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

public class StatisticsExecutorTest extends PlanTestBase {
    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        GlobalStateMgr globalStateMgr = connectContext.getGlobalStateMgr();
        ConnectorPlanTestBase.mockHiveCatalog(connectContext);

        starRocksAssert.withTable("CREATE TABLE `t0_stats` (\n" +
                "  `v1` bigint NULL COMMENT \"\",\n" +
                "  `v2` bigint NULL COMMENT \"\",\n" +
                "  `v3` bigint NULL,\n" +
                "  `v4` date NULL,\n" +
                "  `v5` datetime NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`v1`, `v2`, v3)\n" +
                "DISTRIBUTED BY HASH(`v1`) BUCKETS 3\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"in_memory\" = \"false\"\n" +
                ");");

        OlapTable t0 = (OlapTable) globalStateMgr.getLocalMetastore().getDb("test").getTable("t0_stats");
        Partition partition = new ArrayList<>(t0.getPartitions()).get(0);
        partition.getDefaultPhysicalPartition()
                .updateVisibleVersion(2, LocalDateTime.of(2022, 1, 1, 1, 1, 1)
                        .atZone(Clock.systemDefaultZone().getZone()).toEpochSecond() * 1000);
        setTableStatistics(t0, 20000000);
    }

    @Test
    public void testCollectStatisticSync(@Mocked StmtExecutor executor) throws Exception {
        Config.internal_log_json_format = true;
        // mock
        new MockUp<StmtExecutor>() {
            @Mock
            public void execute() {
            }
        };

        Database database = connectContext.getGlobalStateMgr().getLocalMetastore().getDb("test");
        OlapTable table =
                (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(database.getFullName(), "t0_stats");

        SampleStatisticsCollectJob collectJob = new SampleStatisticsCollectJob(database, table,
                Lists.newArrayList("v1", "v2", "v3", "v4", "v5"),
                StatsConstants.AnalyzeType.SAMPLE,
                StatsConstants.ScheduleType.SCHEDULE,
                Maps.newHashMap()
        );

        String sql = "insert into test.t0 values(1,2,3)";
        ConnectContext context = StatisticUtils.buildConnectContext();

        new Expectations(context) {
            {
                context.getState().getStateType();
                result = QueryState.MysqlStateType.ERR;

                context.getState().getErrorMessage();
                result = "Error";
            }
        };

        AnalyzeStatus analyzeStatus = new NativeAnalyzeStatus();
        Assertions.assertThrows(DdlException.class, () -> collectJob.collectStatisticSync(sql, context, analyzeStatus));

        new Expectations(context) {
            {
                context.getState().getStateType();
                result = QueryState.MysqlStateType.OK;
            }
        };

        collectJob.collectStatisticSync(sql, context, analyzeStatus);

        // The backend reports "too many versions" in lowercase; the job must wait it out and retry
        // instead of failing on the first attempt.
        long oldSleep = Config.statistic_collect_too_many_version_sleep;
        Config.statistic_collect_too_many_version_sleep = 0;
        try {
            new Expectations(context) {
                {
                    context.getState().getStateType();
                    returns(QueryState.MysqlStateType.ERR, QueryState.MysqlStateType.OK);

                    context.getState().getErrorMessage();
                    result = "Failed to load data into tablet 10001, because of too many versions, " +
                            "current/limit: 1001/1000";
                }
            };

            collectJob.collectStatisticSync(sql, context, analyzeStatus);
        } finally {
            Config.statistic_collect_too_many_version_sleep = oldSleep;
        }
    }

    private static final String GROWTH_SUBSETS =
            "hll_union_agg(if(abs(cast(murmur_hash3_32(partition_name) as bigint)) % 3 < 1, ndv, NULL)), " +
            "hll_union_agg(if(abs(cast(murmur_hash3_32(partition_name) as bigint)) % 3 < 2, ndv, NULL)), " +
            "cast(sum(if(abs(cast(murmur_hash3_32(partition_name) as bigint)) % 3 < 1, 1, 0)) as bigint), " +
            "cast(sum(if(abs(cast(murmur_hash3_32(partition_name) as bigint)) % 3 < 2, 1, 0)) as bigint)";

    @Test
    public void testQueryStatisticSync() throws AnalysisException {
        String tableUUID = connectContext.getGlobalStateMgr().getMetadataMgr()
                .getTable(connectContext, "hive0", "partitioned_db", "t1").getUUID();
        // table_uuid is stored hashed (StatisticUtils.hashTableUuidForPkStorage) to stay within
        // BE's primary_key_limit_size; queries match both the hashed and raw value so historical
        // rows written before hashing was introduced remain visible.
        String hashedTableUUID = StatisticUtils.hashTableUuidForPkStorage(tableUUID);
        String tableUUIDPredicate = "table_uuid in (\"" + hashedTableUUID + "\", \"" + tableUUID + "\")";
        new MockUp<StatisticExecutor>() {
            @Mock
            public List<TStatisticData> executeStatisticDQL(ConnectContext context, String sql) {
                Assertions.assertEquals(
                        "SELECT cast(22 as INT), column_name, sum(row_count), cast(sum(data_size) as bigint), " +
                                "hll_union_agg(ndv), sum(null_count),  " +
                                "cast(max(cast(nullif(max, '') as string)) as string), " +
                                "cast(min(cast(nullif(min, '') as string)) as string), " +
                                "max(update_time), cast(count(distinct partition_name) as bigint), " +
                                "cast(sum(hll_cardinality(ndv)) as bigint), " + GROWTH_SUBSETS +
                                " FROM (SELECT *, row_number() " +
                                "over ( partition by partition_name, column_name order by update_time desc) as rn " +
                                "FROM external_column_statistics WHERE " + tableUUIDPredicate +
                                " and column_name in (\"c2\")) dedup_t WHERE rn = 1 GROUP BY column_name UNION ALL " +
                                "SELECT cast(22 as INT), column_name, sum(row_count), cast(sum(data_size) as bigint), " +
                                "hll_union_agg(ndv), sum(null_count),  " +
                                "cast(max(cast(nullif(max, '') as bigint)) as string), " +
                                "cast(min(cast(nullif(min, '') as bigint)) as string), " +
                                "max(update_time), cast(count(distinct partition_name) as bigint), " +
                                "cast(sum(hll_cardinality(ndv)) as bigint), " + GROWTH_SUBSETS +
                                " FROM (SELECT *, row_number() " +
                                "over ( partition by partition_name, column_name order by update_time desc) as rn " +
                                "FROM external_column_statistics WHERE " + tableUUIDPredicate +
                                " and column_name in (\"c1\")) dedup_t WHERE rn = 1 GROUP BY column_name", sql);
                return Lists.newArrayList();
            }
        };

        ConnectContext context = StatisticUtils.buildConnectContext();
        Table table = connectContext.getGlobalStateMgr().getMetadataMgr().getTable(connectContext, "hive0", "partitioned_db",
                "t1");
        StatisticExecutor statisticExecutor = new StatisticExecutor();
        statisticExecutor.queryStatisticSync(context, tableUUID, table, ImmutableList.of("c1", "c2"));
    }

    @Test
    public void testFallsBackWhenABackendCannotSerializeTheCoverageCounts() {
        // A backend that predates the result shape fills nothing in and leaves the version unset, which
        // reaches the frontend as an unreadable result rather than an empty one. Treating that as "no
        // statistics" would send the optimizer back to connector metadata for every external table until
        // the last backend is restarted, so the query is re-asked in the shape that backend does know.
        StatisticExecutor.resetExternalQueryShapeProbe();
        List<String> askedFor = Lists.newArrayList();
        new MockUp<StatisticExecutor>() {
            @Mock
            public List<TStatisticData> executeStatisticDQL(ConnectContext context, String sql) {
                askedFor.add(sql);
                if (sql.contains("count(distinct partition_name)")) {
                    throw new StatisticExecutor.UnsupportedStatisticsVersionException(0);
                }
                return Lists.newArrayList(new TStatisticData());
            }
        };

        try {
            String tableUUID = connectContext.getGlobalStateMgr().getMetadataMgr()
                    .getTable(connectContext, "hive0", "partitioned_db", "t1").getUUID();
            Table table = connectContext.getGlobalStateMgr().getMetadataMgr()
                    .getTable(connectContext, "hive0", "partitioned_db", "t1");
            ConnectContext context = StatisticUtils.buildConnectContext();
            StatisticExecutor statisticExecutor = new StatisticExecutor();

            List<TStatisticData> result =
                    statisticExecutor.queryStatisticSync(context, tableUUID, table, ImmutableList.of("c1"));

            // V4, then V3 (both carry the coverage counts), then the shape every backend knows.
            Assertions.assertEquals(1, result.size());
            Assertions.assertEquals(3, askedFor.size());
            Assertions.assertTrue(askedFor.get(0).contains("murmur_hash3_32(partition_name)"));
            Assertions.assertTrue(askedFor.get(1).contains("count(distinct partition_name)"));
            Assertions.assertFalse(askedFor.get(1).contains("murmur_hash3_32(partition_name)"));
            Assertions.assertFalse(askedFor.get(2).contains("count(distinct partition_name)"));

            // The rejection is remembered, so the next load does not pay for a query it knows will fail.
            askedFor.clear();
            statisticExecutor.queryStatisticSync(context, tableUUID, table, ImmutableList.of("c1"));
            Assertions.assertEquals(1, askedFor.size());
            Assertions.assertFalse(askedFor.get(0).contains("count(distinct partition_name)"));
        } finally {
            StatisticExecutor.resetExternalQueryShapeProbe();
        }
    }

    @Test
    public void testFallsBackOneShapeAtATime() {
        // A backend from the release that added the coverage counts but not the growth checkpoints keeps
        // the coverage-based scaling during the upgrade instead of dropping to the oldest shape.
        StatisticExecutor.resetExternalQueryShapeProbe();
        List<String> askedFor = Lists.newArrayList();
        new MockUp<StatisticExecutor>() {
            @Mock
            public List<TStatisticData> executeStatisticDQL(ConnectContext context, String sql) {
                askedFor.add(sql);
                if (sql.contains("murmur_hash3_32(partition_name)")) {
                    throw new StatisticExecutor.UnsupportedStatisticsVersionException(0);
                }
                return Lists.newArrayList(new TStatisticData());
            }
        };

        try {
            Table table = connectContext.getGlobalStateMgr().getMetadataMgr()
                    .getTable(connectContext, "hive0", "partitioned_db", "t1");
            ConnectContext context = StatisticUtils.buildConnectContext();
            StatisticExecutor statisticExecutor = new StatisticExecutor();

            statisticExecutor.queryStatisticSync(context, table.getUUID(), table, ImmutableList.of("c1"));
            Assertions.assertEquals(2, askedFor.size());
            Assertions.assertTrue(askedFor.get(1).contains("count(distinct partition_name)"));

            askedFor.clear();
            statisticExecutor.queryStatisticSync(context, table.getUUID(), table, ImmutableList.of("c1"));
            Assertions.assertEquals(1, askedFor.size());
            Assertions.assertTrue(askedFor.get(0).contains("count(distinct partition_name)"));
            Assertions.assertFalse(askedFor.get(0).contains("murmur_hash3_32(partition_name)"));
        } finally {
            StatisticExecutor.resetExternalQueryShapeProbe();
        }
    }

    public static StatementBase parseSql(String originStmt) {
        return SqlParser.parse(originStmt, connectContext.getSessionVariable()).get(0);
    }

    public static StatementBase analyzeSuccess(String originStmt) {
        try {
            StatementBase statementBase = parseSql(originStmt);
            Analyzer.analyze(statementBase, connectContext);

            return statementBase;
        } catch (Exception ex) {
            ex.printStackTrace();
            Assertions.fail();
            throw ex;
        }
    }

    @Test
    public void testExecuteAnalyze(@Mocked StatisticExecutor statisticExecutor) {
        ExternalAnalyzeStatus status = new ExternalAnalyzeStatus(1, "test_catalog",
                "test_db", "test_table",
                "test123", Lists.newArrayList(), StatsConstants.AnalyzeType.FULL,
                StatsConstants.ScheduleType.SCHEDULE, Maps.newHashMap(), LocalDateTime.MIN);
        new Expectations() {
            {
                statisticExecutor.collectStatistics((ConnectContext) any, (StatisticsCollectJob) any,
                        (AnalyzeStatus) any,
                        anyBoolean,
                        anyBoolean);
                minTimes = 0;
                result = status;
            }
        };
        String sql = "analyze table hive0.partitioned_db.t1 update histogram on c1";
        AnalyzeStmt stmt = (AnalyzeStmt) analyzeSuccess(sql);
        StmtExecutor executor = new StmtExecutor(connectContext, stmt);
        AnalyzeStatus pendingStatus = new ExternalAnalyzeStatus(1, "", "", "",
                "test123", Lists.newArrayList(), StatsConstants.AnalyzeType.FULL,
                StatsConstants.ScheduleType.SCHEDULE, Maps.newHashMap(), LocalDateTime.MIN);

        Database db = connectContext.getGlobalStateMgr().getMetadataMgr().getDb(connectContext, "hive0", "partitioned_db");
        Table table =
                connectContext.getGlobalStateMgr().getMetadataMgr().getTable(connectContext, "hive0", "partitioned_db", "t1");

        Deencapsulation.invoke(executor, "executeAnalyze", connectContext, stmt, pendingStatus, db, table);
        Assertions.assertTrue(stmt.isExternal());
        Assertions.assertTrue(stmt.getAnalyzeTypeDesc().isHistogram());

        sql = "analyze table hive0.partitioned_db.t1";
        stmt = (AnalyzeStmt) analyzeSuccess(sql);
        executor = new StmtExecutor(connectContext, stmt);
        pendingStatus = new ExternalAnalyzeStatus(1, "", "", "",
                "test123", Lists.newArrayList(), StatsConstants.AnalyzeType.FULL,
                StatsConstants.ScheduleType.SCHEDULE, Maps.newHashMap(), LocalDateTime.MIN);
        Deencapsulation.invoke(executor, "executeAnalyze", connectContext, stmt, pendingStatus, db, table);
        Assertions.assertTrue(stmt.isExternal());
        Assertions.assertFalse(stmt.getAnalyzeTypeDesc().isHistogram());
    }

    @Test
    public void testCollectStatistics() {
        ExternalAnalyzeStatus status = new ExternalAnalyzeStatus(1, "test_catalog",
                "test_db", "test_table",
                "test123", Lists.newArrayList("col1", "col2"), StatsConstants.AnalyzeType.FULL,
                StatsConstants.ScheduleType.ONCE, Maps.newHashMap(), LocalDateTime.MIN);

        Database database = new Database(1, "test_db");
        Table table = HiveTable.builder().setTableName("test_table").build();
        StatisticsCollectJob statisticsCollectJob = new ExternalFullStatisticsCollectJob("test_catalog",
                database, table, List.of(), Lists.newArrayList("col1", "col2"),
                Lists.newArrayList(IntegerType.INT, IntegerType.INT),
                StatsConstants.AnalyzeType.FULL, StatsConstants.ScheduleType.ONCE, Maps.newHashMap());

        new MockUp<ExternalFullStatisticsCollectJob>() {
            @Mock
            public void collect(ConnectContext context, AnalyzeStatus analyzeStatus) throws Exception {
            }
        };

        StatisticExecutor statisticExecutor = new StatisticExecutor();
        statisticExecutor.collectStatistics(connectContext, statisticsCollectJob, status, false,
                true /* resetWarehouse */);

        ExternalBasicStatsMeta externalBasicStatsMeta = GlobalStateMgr.getCurrentState().getAnalyzeMgr().
                getExternalTableBasicStatsMeta("test_catalog", "test_db", "test_table");
        Assertions.assertEquals(externalBasicStatsMeta.getColumnStatsMetaMap().size(), 2);
        Assertions.assertTrue(externalBasicStatsMeta.getColumnStatsMetaMap().containsKey("col1"));
        Assertions.assertTrue(externalBasicStatsMeta.getColumnStatsMetaMap().containsKey("col2"));

        status = new ExternalAnalyzeStatus(1, "test_catalog",
                "test_db", "test_table",
                "test123", Lists.newArrayList("col1", "col3"), StatsConstants.AnalyzeType.FULL,
                StatsConstants.ScheduleType.ONCE, Maps.newHashMap(), LocalDateTime.MIN);
        statisticsCollectJob = new ExternalFullStatisticsCollectJob("test_catalog",
                database, table, List.of(), Lists.newArrayList("col1", "col3"),
                Lists.newArrayList(IntegerType.INT, StringType.STRING),
                StatsConstants.AnalyzeType.FULL, StatsConstants.ScheduleType.ONCE, Maps.newHashMap());
        statisticExecutor.collectStatistics(connectContext, statisticsCollectJob, status, false,
                true /* resetWarehouse */);
        externalBasicStatsMeta = GlobalStateMgr.getCurrentState().getAnalyzeMgr().
                getExternalTableBasicStatsMeta("test_catalog", "test_db", "test_table");
        Assertions.assertEquals(externalBasicStatsMeta.getColumns(), Lists.newArrayList("col1", "col3"));
        Assertions.assertEquals(externalBasicStatsMeta.getColumnStatsMetaMap().size(), 3);
    }

    @Test
    public void testDropHistogramStmt() {
        new MockUp<StatisticExecutor>() {
            @Mock
            public void dropExternalHistogram(ConnectContext statsConnectCtx, String tableUUID,
                                              List<String> columnNames) {
                return;
            }
        };
        String sql = "analyze table hive0.partitioned_db.t1 drop histogram on c1";
        DropHistogramStmt stmt = (DropHistogramStmt) analyzeSuccess(sql);
        StmtExecutor executor = new StmtExecutor(connectContext, stmt);
        Deencapsulation.invoke(executor, "handleDropHistogramStmt");
        Assertions.assertTrue(stmt.isExternal());

        sql = "analyze table test.t0_stats drop histogram on v1, v2";
        stmt = (DropHistogramStmt) analyzeSuccess(sql);
        executor = new StmtExecutor(connectContext, stmt);
        Deencapsulation.invoke(executor, "handleDropHistogramStmt");
        Assertions.assertFalse(stmt.isExternal());
    }

    @Test
    public void testSessionVariableInStats() {
        ConnectContext context = new ConnectContext();
        context.getSessionVariable().setStatisticCollectParallelism(5);
        context.setThreadLocalInfo();

        ConnectContext statsContext = StatisticUtils.buildConnectContext();
        Assertions.assertEquals(1, statsContext.getSessionVariable().getParallelExecInstanceNum());
    }

    @Test
    public void testDropHistogramWithEmptyColumnNames() {
        // Test that dropHistogram and dropExternalHistogram methods handle empty column lists
        // without throwing exceptions (which would happen if SQL with "in ()" was generated)
        StatisticExecutor statisticExecutor = new StatisticExecutor();
        ConnectContext context = StatisticUtils.buildConnectContext();

        // Should not throw any exception when columnNames is empty
        statisticExecutor.dropHistogram(context, 1L, Lists.newArrayList());
        statisticExecutor.dropHistogram(context, 1L, null);

        // Should not throw any exception when columnNames is empty for external histogram
        statisticExecutor.dropExternalHistogram(context, "test-uuid", Lists.newArrayList());
        statisticExecutor.dropExternalHistogram(context, "test-uuid", null);

        // Should not throw any exception for the overloaded version with catalog/db/table names
        statisticExecutor.dropExternalHistogram(context, "catalog", "db", "table", Lists.newArrayList());
        statisticExecutor.dropExternalHistogram(context, "catalog", "db", "table", null);
    }

    private static class RawKeyedCleanupRecorder extends StatisticExecutor {
        private final Optional<Boolean> existsResult;
        private final List<String> checks = new ArrayList<>();
        private final List<String> dmls = new ArrayList<>();

        RawKeyedCleanupRecorder(Optional<Boolean> existsResult) {
            this.existsResult = existsResult;
        }

        @Override
        protected Optional<Boolean> rawKeyedRowExists(ConnectContext statsConnectCtx, String existsSql) {
            checks.add(existsSql);
            return existsResult;
        }

        @Override
        protected boolean executeRawKeyedCleanupDML(ConnectContext statsConnectCtx, String sql) {
            dmls.add(sql);
            return true;
        }
    }

    // In shared-data mode every DELETE on the UNIQUE KEY external statistics tables adds a delete-predicate rowset
    // that later forces a compaction of the whole table, even when it matches nothing. The raw-keyed cleanup that
    // runs after every collection must therefore only DELETE when a raw-keyed row exists in that scope.
    @Test
    public void testRawKeyedCleanupSkipsDeleteWhenNoRawRowExists() {
        ConnectContext context = StatisticUtils.buildConnectContext();
        RawKeyedCleanupRecorder executor = new RawKeyedCleanupRecorder(Optional.of(false));

        Assertions.assertTrue(executor.dropExternalStatRawPartitions(context, "hive.db.tbl.1", List.of("p1"),
                List.of("c1")));
        Assertions.assertTrue(executor.dropExternalHistogramRawColumns(context, "hive.db.tbl.1", List.of("c1")));
        Assertions.assertEquals(2, executor.checks.size());
        Assertions.assertTrue(executor.checks.get(0).startsWith("SELECT 1 FROM _statistics_.external_column_statistics"),
                executor.checks.get(0));
        Assertions.assertTrue(
                executor.checks.get(1).startsWith("SELECT 1 FROM _statistics_.external_histogram_statistics"),
                executor.checks.get(1));
        Assertions.assertTrue(executor.dmls.isEmpty(), executor.dmls.toString());
    }

    @Test
    public void testRawKeyedCleanupDeletesWhenRawRowExists() {
        ConnectContext context = StatisticUtils.buildConnectContext();
        RawKeyedCleanupRecorder executor = new RawKeyedCleanupRecorder(Optional.of(true));

        Assertions.assertTrue(executor.dropExternalStatRawPartitions(context, "hive.db.tbl.1", List.of("p1"),
                List.of("c1")));
        Assertions.assertTrue(executor.dropExternalHistogramRawColumns(context, "hive.db.tbl.1", List.of("c1")));
        Assertions.assertEquals(List.of(
                StatisticSQLBuilder.buildDropExternalStatSQLForPartitions("hive.db.tbl.1", List.of("p1"), List.of("c1")),
                StatisticSQLBuilder.buildDropExternalHistogramSQLForRawUuid("hive.db.tbl.1", List.of("c1"))),
                executor.dmls);
    }

    @Test
    public void testRawKeyedCleanupSkipsDeleteWhenCheckFails() {
        ConnectContext context = StatisticUtils.buildConnectContext();
        RawKeyedCleanupRecorder executor = new RawKeyedCleanupRecorder(Optional.empty());

        Assertions.assertFalse(executor.dropExternalStatRawPartitions(context, "hive.db.tbl.1", List.of("p1"),
                List.of("c1")));
        Assertions.assertFalse(executor.dropExternalHistogramRawColumns(context, "hive.db.tbl.1", List.of("c1")));
        Assertions.assertTrue(executor.dmls.isEmpty(), executor.dmls.toString());
    }

    @Test
    public void testRawKeyedCleanupWithEmptyScopeDoesNothing() {
        ConnectContext context = StatisticUtils.buildConnectContext();
        RawKeyedCleanupRecorder executor = new RawKeyedCleanupRecorder(Optional.of(true));

        Assertions.assertTrue(executor.dropExternalStatRawPartitions(context, "hive.db.tbl.1", List.of(), List.of("c1")));
        Assertions.assertTrue(executor.dropExternalStatRawPartitions(context, "hive.db.tbl.1", List.of("p1"), null));
        Assertions.assertTrue(executor.dropExternalHistogramRawColumns(context, "hive.db.tbl.1", List.of()));
        Assertions.assertTrue(executor.checks.isEmpty());
        Assertions.assertTrue(executor.dmls.isEmpty());
    }

    // The guard tests above stub rawKeyedRowExists; this one runs its real result handling. Treating an empty
    // result as "exists" would silently bring back a DELETE after every collection. The check must run on the
    // caller's statistics context (the one KILL ANALYZE cancels, carrying the job's query timeout) with a fresh
    // statement start time, and must leave that context's pipeline dop as it was.
    @Test
    public void testRawKeyedRowExistsReadsQueryResult() {
        Object[] next = new Object[1];
        List<ConnectContext> usedContexts = new ArrayList<>();
        long[] notBeforeMs = new long[1];
        new MockUp<SimpleExecutor>() {
            @Mock
            public List<TResultBatch> executeDQL(String sql) {
                throw new AssertionError("existence check must run on the caller's statistics context");
            }

            @Mock
            public List<TResultBatch> executeDQL(String sql, ConnectContext context) {
                usedContexts.add(context);
                Assertions.assertTrue(context.getStartTime() >= notBeforeMs[0],
                        "probe ran with a stale statement start time");
                context.getSessionVariable().setPipelineDop(0);
                if (next[0] instanceof RuntimeException) {
                    throw (RuntimeException) next[0];
                }
                @SuppressWarnings("unchecked")
                List<TResultBatch> result = (List<TResultBatch>) next[0];
                return result;
            }
        };
        StatisticExecutor executor = new StatisticExecutor();
        ConnectContext context = StatisticUtils.buildConnectContext();
        context.getSessionVariable().setPipelineDop(3);
        // As if the previous statement on this context started 10 minutes ago.
        context.setStartTime(Instant.now().minusSeconds(600));
        notBeforeMs[0] = System.currentTimeMillis();

        next[0] = null;
        Assertions.assertEquals(Optional.of(false), executor.rawKeyedRowExists(context, "SELECT 1"));
        next[0] = List.of();
        Assertions.assertEquals(Optional.of(false), executor.rawKeyedRowExists(context, "SELECT 1"));
        next[0] = List.of(new TResultBatch());
        Assertions.assertEquals(Optional.of(false), executor.rawKeyedRowExists(context, "SELECT 1"));
        next[0] = List.of(new TResultBatch().setRows(new ArrayList<>()));
        Assertions.assertEquals(Optional.of(false), executor.rawKeyedRowExists(context, "SELECT 1"));
        next[0] = List.of(new TResultBatch().setRows(new ArrayList<>()), new TResultBatch().setRows(
                List.of(ByteBuffer.wrap("{\"data\":[\"1\"]}".getBytes(StandardCharsets.UTF_8)))));
        Assertions.assertEquals(Optional.of(true), executor.rawKeyedRowExists(context, "SELECT 1"));
        next[0] = new RuntimeException("statistics query failed");
        Assertions.assertEquals(Optional.empty(), executor.rawKeyedRowExists(context, "SELECT 1"));

        Assertions.assertEquals(6, usedContexts.size());
        for (ConnectContext used : usedContexts) {
            Assertions.assertSame(context, used);
        }
        Assertions.assertEquals(3, context.getSessionVariable().getPipelineDop());
    }
}
