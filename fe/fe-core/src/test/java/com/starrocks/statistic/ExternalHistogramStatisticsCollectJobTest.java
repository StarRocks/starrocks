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

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.thrift.TStatisticData;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
import mockit.Mock;
import mockit.MockUp;
import org.apache.velocity.VelocityContext;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

public class ExternalHistogramStatisticsCollectJobTest extends HistogramStatisticsCollectJobTestBase {
    @Test
    public void testIcebergHistogramNullsTheMostCommonValuesInTheProjection() {
        ExternalHistogramTraits traits = icebergTraits();
        String sql = traits.buildHistogramQuery(0.1, 64L, Map.of("1", "10"), "c1", IntegerType.BIGINT);
        // nulled in the projection, so the scan predicate cannot prune the files holding the MCVs
        Assertions.assertTrue(sql.contains("SELECT if(`c1` in (1), NULL, `c1`) as column_key"), sql);
        Assertions.assertFalse(sql.contains("not in"), sql);
    }

    @Test
    public void testHistogramRejectsNonFiniteMostCommonValues() {
        ExternalHistogramTraits traits = icebergTraits();
        // NaN and the infinities have no SQL literal to exclude them with
        Assertions.assertThrows(SemanticException.class, () -> traits.buildHistogramQuery(
                0.1, 64L, Map.of("Infinity", "10"), "c1", FloatType.DOUBLE));
        Assertions.assertTrue(traits.buildHistogramQuery(0.1, 64L, Map.of("1.5", "10"), "c1", FloatType.DOUBLE)
                .contains("in (1.5)"));
    }

    @Test
    public void testIcebergWeightedSampleWeightsTheQueries() {
        ExternalHistogramTraits traits = icebergTraits();
        // the MCV counts sum the sample weight, the histogram's row sample scales its ratio by it
        String mcv = traits.buildMcvQuery("c1");
        // a value whose weighted count rounds to 0 is no MCV
        Assertions.assertTrue(mcv.contains("cast(round(sum(`$sample_weight`)) as bigint) as column_value"), mcv);
        // ranked by the unrounded weighted count
        Assertions.assertTrue(mcv.contains(
                "group by `c1` having sum(`$sample_weight`) >= 0.5 order by sum(`$sample_weight`) desc"), mcv);
        String histogram = traits.buildHistogramQuery(0.1, 64L, Map.of(), "c1", IntegerType.BIGINT);
        Assertions.assertTrue(histogram.contains("where rand() <= 0.1 * `$sample_weight` and `c1` is not null"),
                histogram);
        // a char column's tail bucket sums the weight of the non-MCV rows and rounds once; an empty sample keeps a
        // zero count, not NULL
        String tail = traits.buildBucketsQuery(null, null, "c1", VarcharType.VARCHAR, Map.of("a", "3"));
        Assertions.assertTrue(tail.contains(
                "greatest(0, coalesce(round(sum(if(`c1` in (\"a\"), 0, `$sample_weight`))), 0) - 0)"), tail);
        String noMcv = traits.buildBucketsQuery(null, null, "c1", VarcharType.VARCHAR, Map.of());
        Assertions.assertTrue(noMcv.contains("greatest(0, coalesce(round(sum(`$sample_weight`)), 0) - 0)"), noMcv);
    }

    @Test
    public void testWeightedSampleCanBeTurnedOff() {
        Map<String, String> properties = new HashMap<>();
        properties.put(StatsConstants.EXTERNAL_HISTOGRAM_WEIGHTED_SAMPLE, "false");
        ExternalHistogramTraits traits = icebergTraits(properties);
        String mcv = traits.buildMcvQuery("c1");
        Assertions.assertTrue(mcv.contains("count(`c1`) as column_value"), mcv);
        Assertions.assertFalse(mcv.contains("$sample_weight"), mcv);
        Assertions.assertFalse(mcv.contains("having"), mcv);
        String histogram = traits.buildHistogramQuery(0.1, 64L, Map.of(), "c1", IntegerType.BIGINT);
        Assertions.assertTrue(histogram.contains("where rand() <= 0.1 and `c1` is not null"), histogram);
    }

    @Test
    public void testWeightedSampleNeedsTheTableToSupportIt() {
        Table table = Mockito.mock(Table.class);
        Mockito.when(table.isIcebergTable()).thenReturn(false);
        ExternalHistogramStatisticsCollectJob job = new ExternalHistogramStatisticsCollectJob("hive0",
                new Database(1, "db1"), table, List.of("c1"), List.of(IntegerType.BIGINT),
                StatsConstants.AnalyzeType.HISTOGRAM, StatsConstants.ScheduleType.ONCE, Maps.newHashMap());
        Assertions.assertFalse(job.isWeightedSample());
        Assertions.assertTrue(icebergJob(Maps.newHashMap()).isWeightedSample());
        // without a files cap the scan takes the uniform pick, so the queries stay unweighted
        Map<String, String> noFilesCap = new HashMap<>();
        noFilesCap.put(StatsConstants.EXTERNAL_ANALYZE_SCAN_FILES_CAP, "0");
        Assertions.assertFalse(icebergJob(noFilesCap).isWeightedSample());
    }

    @Test
    public void testDeltaHistogramNullsTheMostCommonValuesInTheProjection() {
        ExternalHistogramTraits traits = deltaTraits();
        String sql = traits.buildHistogramQuery(0.1, 64L, Map.of("1", "10"), "c1", IntegerType.BIGINT);
        Assertions.assertTrue(sql.contains("SELECT if(`c1` in (1), NULL, `c1`) as column_key"), sql);
        Assertions.assertFalse(sql.contains("not in"), sql);
    }

    private static ExternalHistogramTraits deltaTraits() {
        Table table = Mockito.mock(Table.class);
        Mockito.when(table.isDeltalakeTable()).thenReturn(true);
        Mockito.when(table.capsStatisticsScans()).thenReturn(true);
        Mockito.when(table.getName()).thenReturn("t1");
        Mockito.when(table.getUUID()).thenReturn("delta0.db1.t1");
        ExternalHistogramStatisticsCollectJob job = new ExternalHistogramStatisticsCollectJob("delta0",
                new Database(1, "db1"), table, List.of("c1"), List.of(IntegerType.BIGINT),
                StatsConstants.AnalyzeType.HISTOGRAM, StatsConstants.ScheduleType.ONCE, Maps.newHashMap());
        return new ExternalHistogramTraits(job, new HistogramCollectParams(Map.of(
                StatsConstants.HISTOGRAM_SAMPLE_RATIO, "0.1",
                StatsConstants.HISTOGRAM_BUCKET_NUM, "64",
                StatsConstants.HISTOGRAM_MCV_SIZE, "100",
                StatsConstants.HISTOGRAM_COLLECT_BUCKET_NDV_MODE, "none")));
    }

    private static ExternalHistogramTraits icebergTraits() {
        return icebergTraits(Maps.newHashMap());
    }

    private static ExternalHistogramStatisticsCollectJob icebergJob(Map<String, String> properties) {
        Table table = Mockito.mock(Table.class);
        Mockito.when(table.isIcebergTable()).thenReturn(true);
        Mockito.when(table.capsStatisticsScans()).thenReturn(true);
        Mockito.when(table.supportsWeightedStatisticsSample()).thenReturn(true);
        Mockito.when(table.getName()).thenReturn("t1");
        Mockito.when(table.getUUID()).thenReturn("iceberg0.db1.t1");
        return new ExternalHistogramStatisticsCollectJob("iceberg0",
                new Database(1, "db1"), table, List.of("c1"), List.of(IntegerType.BIGINT),
                StatsConstants.AnalyzeType.HISTOGRAM, StatsConstants.ScheduleType.ONCE, properties);
    }

    private static ExternalHistogramTraits icebergTraits(Map<String, String> properties) {
        ExternalHistogramStatisticsCollectJob job = icebergJob(properties);
        return new ExternalHistogramTraits(job, new HistogramCollectParams(Map.of(
                StatsConstants.HISTOGRAM_SAMPLE_RATIO, "0.1",
                StatsConstants.HISTOGRAM_BUCKET_NUM, "64",
                StatsConstants.HISTOGRAM_MCV_SIZE, "100",
                StatsConstants.HISTOGRAM_COLLECT_BUCKET_NDV_MODE, "none")));
    }

    @Test
    public void testColumnNameSqlEscaping() {
        String columnName = "a\\b'c";
        Database db = new Database(1, "test");
        OlapTable table = new OlapTable();
        table.setId(2);
        table.setName("t0");
        ExternalHistogramStatisticsCollectJob job = new ExternalHistogramStatisticsCollectJob(
                "hive0", db, table, Lists.newArrayList(columnName), Lists.newArrayList(IntegerType.BIGINT),
                StatsConstants.AnalyzeType.HISTOGRAM, StatsConstants.ScheduleType.ONCE, Maps.newHashMap());

        VelocityContext context = HistogramStatisticsUtils.buildBaseContext(
                db, table, job.getCatalogName(), columnName);
        assertSqlLiteralRoundTrips(columnName, (String) context.get("columnNameStr"));
    }

    @Test
    public void testBatchInsertCombinesMultipleColumnTypes() throws Exception {
        try (ExternalHistogramBatchFixture fixture = new ExternalHistogramBatchFixture(connectContext)) {
            fixture.setBufferSize(20L * 1024 * 1024);

            fixture.collect();

            String expectedSql = """
                    INSERT INTO _statistics_.external_histogram_statistics(\
                    table_uuid, column_name, catalog_name, db_name, table_name, buckets, mcv, update_time) VALUES \
                    ('%s', 'v2', 'hive0', 'test', 't0_stats', '[["1","2","3","4"]]', '[["1","10"]]', NOW()), \
                    ('%s', 'v7', 'hive0', 'test', 't0_stats', '[["1","2","3","4"]]', '[["1","10"]]', NOW());
                    """.formatted(fixture.tableUuidHash(), fixture.tableUuidHash()).strip();
            Assertions.assertEquals(Lists.newArrayList(expectedSql), fixture.batchInsertSql());
        }
    }

    @Test
    public void testBatchInsertPreservesNullForEmptyBuckets() throws Exception {
        try (ExternalHistogramBatchFixture fixture = new ExternalHistogramBatchFixture(connectContext)) {
            fixture.setBufferSize(20L * 1024 * 1024);
            fixture.returnEmptyV2Histogram();

            fixture.collect();

            String expectedSql = """
                    INSERT INTO _statistics_.external_histogram_statistics(\
                    table_uuid, column_name, catalog_name, db_name, table_name, buckets, mcv, update_time) VALUES \
                    ('%s', 'v2', 'hive0', 'test', 't0_stats', NULL, '[["1","10"]]', NOW()), \
                    ('%s', 'v7', 'hive0', 'test', 't0_stats', \
                    '[["1","2","3","4"]]', '[["1","10"]]', NOW());
                    """.formatted(fixture.tableUuidHash(), fixture.tableUuidHash()).strip();
            Assertions.assertEquals(Lists.newArrayList(expectedSql), fixture.batchInsertSql());
        }
    }

    @Test
    public void testBatchInsertCalculatesMcvsAndHistogramsForMultipleColumnTypes() throws Exception {
        try (ExternalHistogramBatchFixture fixture = new ExternalHistogramBatchFixture(connectContext)) {
            fixture.setBufferSize(20L * 1024 * 1024);

            fixture.collect();

            String expectedV2McvSql = """
                    select cast(version as INT), cast(column_key as varchar), cast(column_value as varchar)
                    from (select 7 as version, `v2` as column_key, count(`v2`) as column_value
                        from `hive0`.`test`.`t0_stats`
                        where `v2` is not null
                        group by `v2`
                        order by column_value desc limit 100
                    ) t
                    """;
            String expectedV2HistogramSql = """
                    SELECT cast(7 as INT), 'v2',
                    histogram(`column_key`, cast(64 as int), cast(0.1 as double))
                    FROM (
                        SELECT column_key FROM (
                            SELECT `v2` as column_key
                            FROM `hive0`.`test`.`t0_stats`
                            where rand() <= 0.1 and `v2` is not null and `v2` not in (1)
                        ) s
                        where column_key is not null
                        ORDER BY column_key LIMIT 10000000
                    ) t
                    """;
            String expectedV7McvSql = """
                    select cast(version as INT), cast(column_key as varchar), cast(column_value as varchar)
                    from (select 7 as version, `v7` as column_key, count(`v7`) as column_value
                        from `hive0`.`test`.`t0_stats`
                        where `v7` is not null
                        group by `v7`
                        order by column_value desc limit 100
                    ) t
                    """;
            String expectedV7HistogramSql = """
                    SELECT cast(7 as INT), 'v7',
                    concat('[["Infinity","Infinity",',
                        cast(cast(greatest(0, count(`v7`) - 10) as bigint) as varchar),
                        ',0]]')
                    FROM `hive0`.`test`.`t0_stats` where `v7` is not null
                    """;
            assertSqlStatements(
                    Lists.newArrayList(
                            expectedV2McvSql, expectedV2HistogramSql, expectedV7McvSql, expectedV7HistogramSql),
                    fixture.statisticsQueries());
        }
    }

    @Test
    public void testStatisticsQueriesRunUnderTheScanCaps() throws Exception {
        long originalRowsCap = Config.connector_table_analyze_scan_rows_cap;
        long sessionRowsCap = connectContext.getSessionVariable().getExternalStatsScanRowsCap();
        Config.connector_table_analyze_scan_rows_cap = 12345;
        try (ExternalHistogramBatchFixture fixture = new ExternalHistogramBatchFixture(connectContext)) {
            fixture.setBufferSize(20L * 1024 * 1024);

            fixture.collect();

            // the MCV and histogram queries of both columns read at most the capped rows
            Assertions.assertEquals(4, fixture.scanRowsCaps().size());
            Assertions.assertTrue(fixture.scanRowsCaps().stream().allMatch(cap -> cap == 12345),
                    fixture.scanRowsCaps().toString());
            // and the session is left as it was
            Assertions.assertEquals(sessionRowsCap, connectContext.getSessionVariable().getExternalStatsScanRowsCap());
        } finally {
            Config.connector_table_analyze_scan_rows_cap = originalRowsCap;
        }
    }

    @Test
    public void testBatchInsertFlushesRowsAtBufferLimit() throws Exception {
        try (ExternalHistogramBatchFixture fixture = new ExternalHistogramBatchFixture(connectContext)) {
            fixture.setBufferSize(1);

            fixture.collect();

            String expectedV2Sql = """
                    INSERT INTO _statistics_.external_histogram_statistics(\
                    table_uuid, column_name, catalog_name, db_name, table_name, buckets, mcv, update_time) VALUES \
                    ('%s', 'v2', 'hive0', 'test', 't0_stats', '[["1","2","3","4"]]', '[["1","10"]]', NOW());
                    """.formatted(fixture.tableUuidHash()).strip();
            String expectedV7Sql = """
                    INSERT INTO _statistics_.external_histogram_statistics(\
                    table_uuid, column_name, catalog_name, db_name, table_name, buckets, mcv, update_time) VALUES \
                    ('%s', 'v7', 'hive0', 'test', 't0_stats', '[["1","2","3","4"]]', '[["1","10"]]', NOW());
                    """.formatted(fixture.tableUuidHash()).strip();
            Assertions.assertEquals(
                    Lists.newArrayList(expectedV2Sql, expectedV7Sql), fixture.batchInsertSql());
        }
    }

    @Test
    public void testBatchInsertCleansInsertedColumns() throws Exception {
        try (ExternalHistogramBatchFixture fixture = new ExternalHistogramBatchFixture(connectContext)) {
            fixture.setBufferSize(20L * 1024 * 1024);

            fixture.collect();

            Assertions.assertEquals(1, fixture.cleanupCallCount());
            Assertions.assertEquals(Lists.newArrayList("v2", "v7"), fixture.cleanedColumns());
        }
    }

    @Test
    public void testBatchInsertCleansInsertedColumnsAfterFailure() throws Exception {
        try (ExternalHistogramBatchFixture fixture = new ExternalHistogramBatchFixture(connectContext)) {
            fixture.setBufferSize(20L * 1024 * 1024);
            fixture.failOnSecondColumn();

            // One column's histogram says nothing about another's, so the job keeps what it got instead of
            // discarding a table's histograms because one column could not be scanned.
            fixture.collect();

            Assertions.assertEquals(1, fixture.batchInsertSql().size());
            Assertions.assertEquals(1, fixture.cleanupCallCount());
            Assertions.assertEquals(Lists.newArrayList("v2"), fixture.cleanedColumns());
            // The job finishes, but says what it lost, and only claims a histogram for the column it wrote.
            Assertions.assertEquals(Lists.newArrayList("v2"), fixture.collectedColumns());
            Assertions.assertTrue(fixture.analyzeStatus().getReason().contains("partially failed but tolerated 1/2"),
                    fixture.analyzeStatus().getReason());
            Assertions.assertTrue(fixture.analyzeStatus().getReason().contains("mock second-column failure"),
                    fixture.analyzeStatus().getReason());
        }
    }

    @Test
    public void testEveryColumnFailingIsStillAFailedJob() throws Exception {
        try (ExternalHistogramBatchFixture fixture = new ExternalHistogramBatchFixture(connectContext)) {
            fixture.setBufferSize(20L * 1024 * 1024);
            fixture.failEveryColumn();

            // Nothing was collected, so there is no partial result to keep and no reason to report success.
            RuntimeException exception = Assertions.assertThrows(RuntimeException.class, fixture::collect);

            Assertions.assertEquals("mock every-column failure", exception.getMessage());
            Assertions.assertTrue(fixture.batchInsertSql().isEmpty());
            Assertions.assertTrue(fixture.collectedColumns().isEmpty());
        }
    }

    @Test
    public void testBatchInsertFlushesCompletedRowsBeforeInvalidHistogramResult() throws Exception {
        try (ExternalHistogramBatchFixture fixture = new ExternalHistogramBatchFixture(connectContext)) {
            fixture.setBufferSize(20L * 1024 * 1024);
            fixture.returnNoSecondColumnHistogramResults();

            fixture.collect();

            Assertions.assertTrue(fixture.analyzeStatus().getReason().contains(
                    "Expected exactly one external histogram result for column v7, but got 0"),
                    fixture.analyzeStatus().getReason());
            Assertions.assertEquals(1, fixture.batchInsertSql().size());
            Assertions.assertTrue(fixture.batchInsertSql().get(0).contains("'v2'"));
            Assertions.assertFalse(fixture.batchInsertSql().get(0).contains("'v7'"));
            Assertions.assertEquals(1, fixture.cleanupCallCount());
            Assertions.assertEquals(Lists.newArrayList("v2"), fixture.cleanedColumns());
        }
    }

    @Test
    public void testBatchInsertCreatesFreshStatementForRetry() throws Exception {
        try (ExternalHistogramBatchFixture fixture = new ExternalHistogramBatchFixture(connectContext)) {
            fixture.setBufferSize(20L * 1024 * 1024);

            fixture.collect();

            Assertions.assertEquals(1, fixture.batchInsertSql().size());
            Assertions.assertNotSame(fixture.firstBatchInsertStatement(), fixture.firstRetryBatchInsertStatement());
        }
    }

    @Test
    public void testSharedMemoryLimitIsWaitedOut() throws Exception {
        try (ExternalHistogramBatchFixture fixture = new ExternalHistogramBatchFixture(connectContext)) {
            fixture.setBufferSize(20L * 1024 * 1024);
            // The query pool is shared: a neighbour filled it, and the rejection clears once that one ends.
            fixture.failFirstQueriesWith(2, "Memory of query_pool exceed limit. try consume:2684354560 " +
                    "Backend: 172.26.80.58, Used: 45366981455, Limit: 48061935636. " +
                    "Mem usage has exceed the limit of query pool: BE:10004");

            fixture.collect();

            Assertions.assertNull(fixture.analyzeStatus().getReason());
            Assertions.assertEquals(Lists.newArrayList("v2", "v7"), fixture.collectedColumns());
        }
    }

    @Test
    public void testStatementOwnMemoryLimitIsNotRetried() throws Exception {
        try (ExternalHistogramBatchFixture fixture = new ExternalHistogramBatchFixture(connectContext)) {
            fixture.setBufferSize(20L * 1024 * 1024);
            fixture.failFirstQueriesWith(1, "Memory of rg1 exceed limit. Pipeline Backend: 172.26.80.57, " +
                    "Used: 100, Limit: 50. Mem usage has exceed the big query limit of the resource group [rg1]. " +
                    "You can change the limit by modifying [big_query_mem_limit] of this group: BE:10004");

            fixture.collect();

            // v2 fails straight away and is tolerated as a column failure; v7 is unaffected.
            Assertions.assertTrue(fixture.analyzeStatus().getReason().contains("big query limit"),
                    fixture.analyzeStatus().getReason());
            Assertions.assertEquals(Lists.newArrayList("v7"), fixture.collectedColumns());
        }
    }

    private static class ExternalHistogramBatchFixture implements AutoCloseable {
        private static final String HISTOGRAM = "[[\"1\",\"2\",\"3\",\"4\"]]";

        private final ConnectContext context;
        private final OlapTable table;
        private final ExternalHistogramStatisticsCollectJob job;
        private final AtomicInteger cleanupCalls = new AtomicInteger();
        private final AtomicInteger failSecondColumn = new AtomicInteger();
        private final AtomicInteger failEveryColumn = new AtomicInteger();
        private final AtomicInteger failuresLeft = new AtomicInteger();
        private String failureMessage;
        private final List<String> cleanedColumns = new ArrayList<>();
        private boolean emptyV2Histogram;
        private boolean noSecondColumnHistogramResults;
        private final List<String> statisticsQueries = new ArrayList<>();
        private final List<Long> scanRowsCaps = new ArrayList<>();
        private final List<StatementBase> batchInsertStatements = new ArrayList<>();
        private final List<StatementBase> retryBatchInsertStatements = new ArrayList<>();
        private final List<String> batchInsertSql = new ArrayList<>();
        private final long originalBufferSize = Config.histogram_batch_insert_buffer_size;
        private final AnalyzeStatus analyzeStatus = new NativeAnalyzeStatus();

        private ExternalHistogramBatchFixture(ConnectContext context) {
            this.context = context;
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
            table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(db.getFullName(), "t0_stats");

            Map<String, String> properties = new HashMap<>();
            properties.put(StatsConstants.HISTOGRAM_SAMPLE_RATIO, "0.1");
            properties.put(StatsConstants.HISTOGRAM_BUCKET_NUM, "64");
            properties.put(StatsConstants.HISTOGRAM_MCV_SIZE, "100");
            // The external flavour ignores the bucket-NDV mode, but AnalyzeStmtAnalyzer always fills it in.
            properties.put(StatsConstants.HISTOGRAM_COLLECT_BUCKET_NDV_MODE, "none");
            job = new ExternalHistogramStatisticsCollectJob(
                    "hive0", db, table, Lists.newArrayList("v2", "v7"),
                    Lists.newArrayList(IntegerType.BIGINT, VarcharType.VARCHAR),
                    StatsConstants.AnalyzeType.HISTOGRAM, StatsConstants.ScheduleType.ONCE, properties);

            new MockUp<StatisticExecutor>() {
                @Mock
                public List<TStatisticData> executeStatisticDQL(ConnectContext ctx, String sql) {
                    statisticsQueries.add(sql);
                    scanRowsCaps.add(ctx.getSessionVariable().getExternalStatsScanRowsCap());
                    if (failuresLeft.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                        throw new RuntimeException(failureMessage);
                    }
                    if (failEveryColumn.get() != 0) {
                        throw new RuntimeException("mock every-column failure");
                    }
                    if (failSecondColumn.get() != 0 && sql.contains("`v7`")) {
                        throw new RuntimeException("mock second-column failure");
                    }
                    if (noSecondColumnHistogramResults && sql.contains("'v7'")) {
                        return Lists.newArrayList();
                    }

                    TStatisticData data = new TStatisticData();
                    if (sql.toLowerCase().contains("group by")) {
                        data.columnName = "1";
                        data.histogram = "10";
                    } else if (emptyV2Histogram && sql.contains("'v2'")) {
                        data.histogram = null;
                    } else {
                        data.histogram = HISTOGRAM;
                    }
                    return Lists.newArrayList(data);
                }

                @Mock
                public boolean dropExternalHistogramRawColumns(
                        ConnectContext ctx, String tableUUID, List<String> columns) {
                    cleanupCalls.incrementAndGet();
                    cleanedColumns.clear();
                    cleanedColumns.addAll(columns);
                    return true;
                }
            };

            // Keep the retry logic, drop the waiting.
            new MockUp<StatisticsCollectJob>() {
                @Mock
                protected long retryBackoffMillis(int attempt) {
                    return 0;
                }
            };

            new MockUp<ExternalHistogramStatisticsCollectJob>() {
                @Mock
                public void collectStatisticSync(
                        Supplier<StatementBase> statementSupplier, ConnectContext ctx, AnalyzeStatus status) {
                    StatementBase statement = statementSupplier.get();
                    batchInsertStatements.add(statement);
                    retryBatchInsertStatements.add(statementSupplier.get());
                    batchInsertSql.add(statement.getOrigStmt().getOrigStmt());
                }
            };
        }

        private void setBufferSize(long bufferSize) {
            Config.histogram_batch_insert_buffer_size = bufferSize;
        }

        private void failOnSecondColumn() {
            failSecondColumn.set(1);
        }

        private void failFirstQueriesWith(int count, String message) {
            failureMessage = message;
            failuresLeft.set(count);
        }

        private void failEveryColumn() {
            failEveryColumn.set(1);
        }

        private void returnEmptyV2Histogram() {
            emptyV2Histogram = true;
        }

        private void returnNoSecondColumnHistogramResults() {
            noSecondColumnHistogramResults = true;
        }

        private void collect() throws Exception {
            job.collect(context, analyzeStatus);
        }

        private AnalyzeStatus analyzeStatus() {
            return analyzeStatus;
        }

        private List<Long> scanRowsCaps() {
            return scanRowsCaps;
        }

        private List<String> collectedColumns() {
            return job.getCollectedColumns();
        }

        private String tableUuidHash() {
            return StatisticUtils.hashTableUuidForPkStorage(table.getUUID());
        }

        private List<String> batchInsertSql() {
            return batchInsertSql;
        }

        private int cleanupCallCount() {
            return cleanupCalls.get();
        }

        private List<String> cleanedColumns() {
            return cleanedColumns;
        }

        private List<String> statisticsQueries() {
            return statisticsQueries;
        }

        private StatementBase firstBatchInsertStatement() {
            return batchInsertStatements.get(0);
        }

        private StatementBase firstRetryBatchInsertStatement() {
            return retryBatchInsertStatements.get(0);
        }

        @Override
        public void close() {
            Config.histogram_batch_insert_buffer_size = originalBufferSize;
        }
    }
}
