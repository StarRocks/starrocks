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
import com.google.gson.JsonArray;
import com.google.gson.JsonParser;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.connector.ConnectorPartitionTraits;
import com.starrocks.connector.PartitionInfo;
import com.starrocks.connector.iceberg.Partition;
import com.starrocks.connector.partitiontraits.IcebergPartitionTraits;
import com.starrocks.planner.ExchangeNode;
import com.starrocks.planner.PlanFragment;
import com.starrocks.planner.PlanNode;
import com.starrocks.planner.TableFunctionNode;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.plan.ConnectorPlanTestBase;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.sql.plan.PlanTestNoneDBBase;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.TStatisticData;
import com.starrocks.type.Type;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

// Batched collection queries, the file-unit NDV inputs of a truncated unpartitioned table, and the stratified
// SAMPLE estimate, driven through the job with the connector metadata and the backend stubbed out.
public class ExternalStatsBatchStrataTest extends PlanTestNoneDBBase {
    private static final String CATALOG = "iceberg0";

    @TempDir
    public static File temp;

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestNoneDBBase.beforeClass();
        ConnectorPlanTestBase.mockAllCatalogs(connectContext, newFolder(temp, "junit").toURI().toString());
    }

    private static Database db(String dbName) {
        return connectContext.getGlobalStateMgr().getMetadataMgr().getDb(connectContext, CATALOG, dbName);
    }

    private static Table table(String dbName, String tableName) {
        return connectContext.getGlobalStateMgr().getMetadataMgr().getTable(connectContext, CATALOG, dbName,
                tableName);
    }

    private static List<String> columnsOf(Table table) {
        return table.getBaseSchema().stream().map(c -> c.getName()).collect(Collectors.toList());
    }

    private static List<Type> typesOf(Table table) {
        return table.getBaseSchema().stream().map(c -> c.getType()).collect(Collectors.toList());
    }

    // Every partition has `rows` live rows; scan sizes are {1 file, 10 bytes, preDeleteRows}. The mock catalog's
    // partitions carry no spec id, so they get the table's current one (id 0).
    private static void mockSizes(long rows, long preDeleteRows) {
        new MockUp<IcebergPartitionTraits>() {
            @Mock
            public List<PartitionInfo> getPartitions(List<String> names) {
                List<PartitionInfo> result = new ArrayList<>();
                names.forEach(n -> result.add(new Partition(1L, 0)));
                return result;
            }

            @Mock
            public Map<String, Long> getPartitionRowCounts(List<String> names) {
                Map<String, Long> result = new HashMap<>();
                names.forEach(n -> result.put(n, rows));
                return result;
            }

            @Mock
            public Map<String, long[]> getPartitionScanSizes(List<String> names) {
                Map<String, long[]> result = new HashMap<>();
                names.forEach(n -> result.put(n, new long[] {1, 10, preDeleteRows}));
                return result;
            }
        };
    }

    private static ExternalFullStatisticsCollectJob fullJob(String dbName, String tableName) {
        Table table = table(dbName, tableName);
        return (ExternalFullStatisticsCollectJob) StatisticsCollectJobFactory.buildExternalStatisticsCollectJob(
                CATALOG, db(dbName), table, null, columnsOf(table), StatsConstants.AnalyzeType.FULL,
                StatsConstants.ScheduleType.ONCE, Maps.newHashMap());
    }

    private static List<ExternalFullStatisticsCollectJob.CollectTask> batchedTasks(String dbName, String tableName,
                                                                                    String shape) {
        String saved = Config.connector_table_analyze_collect_sql_shape;
        Config.connector_table_analyze_collect_sql_shape = shape;
        try {
            mockSizes(100, 100);
            ExternalFullStatisticsCollectJob job = fullJob(dbName, tableName);
            job.prepareScanBudget(0, 0, 1_000_000, 1);
            return job.buildCollectSQLList(1);
        } finally {
            Config.connector_table_analyze_collect_sql_shape = saved;
        }
    }

    private static int countOf(String text, String part) {
        int n = 0;
        for (int i = text.indexOf(part); i >= 0; i = text.indexOf(part, i + 1)) {
            n++;
        }
        return n;
    }

    @Test
    public void testPartitionNameLiteralEscapesApostrophes() {
        Table t1 = table("partitioned_db", "t1");
        Assertions.assertEquals("'a''b'", ExternalFullStatisticsCollectJob.partitionNameLiteral(t1, "a'b", Set.of()));
    }

    // The name a query returns is the key its rows are stored under: it must parse back to the partition's name.
    @Test
    public void testPartitionNameWithBackslashAndApostrophe() {
        Table t1 = table("partitioned_db", "t1");
        List<String> names = List.of("date=C:\\tmp\\O'Brien", "date=x");
        String literal = "'date=C:\\\\tmp\\\\O''Brien'";
        String saved = Config.connector_table_analyze_collect_sql_shape;
        try {
            mockSizes(100, 100);
            for (String shape : List.of("agg", "cte")) {
                Config.connector_table_analyze_collect_sql_shape = shape;
                // One partition per query, then both in one.
                for (List<String> partitions : List.of(names.subList(0, 1), names)) {
                    ExternalFullStatisticsCollectJob job =
                            (ExternalFullStatisticsCollectJob) StatisticsCollectJobFactory
                                    .buildExternalStatisticsCollectJob(CATALOG, db("partitioned_db"), t1, partitions,
                                            columnsOf(t1), StatsConstants.AnalyzeType.FULL,
                                            StatsConstants.ScheduleType.ONCE, Maps.newHashMap());
                    job.prepareScanBudget(0, 0, 1_000_000, 1);
                    List<ExternalFullStatisticsCollectJob.CollectTask> tasks = job.buildCollectSQLList(1);
                    Assertions.assertEquals(partitions, tasks.get(0).getPartitionNames());
                    assertContains(tasks.get(0).getSql(), literal, "`date` = 'C:\\\\tmp\\\\O''Brien'");
                }
            }
        } finally {
            Config.connector_table_analyze_collect_sql_shape = saved;
        }
    }

    @Test
    public void testBatchedIdentityPartitions() {
        for (String shape : List.of("agg", "cte")) {
            List<ExternalFullStatisticsCollectJob.CollectTask> tasks = batchedTasks("partitioned_db", "t1", shape);
            ExternalFullStatisticsCollectJob.CollectTask batched = tasks.stream()
                    .filter(t -> t.getPartitionNames().size() > 1).findFirst().orElseThrow();
            // Grouped by the identity partition column, named by a CASE over the groups.
            assertContains(batched.getSql(), "GROUP BY", "CASE WHEN");
            Assertions.assertFalse(batched.getSql().contains("__sr_stats_partition_name"), batched.getSql());
            Assertions.assertTrue(batched.getPartitionName().startsWith("["), batched.getPartitionName());
        }
    }

    @Test
    public void testBatchedTransformPartitions() {
        for (String shape : List.of("agg", "cte")) {
            List<ExternalFullStatisticsCollectJob.CollectTask> tasks =
                    batchedTasks("partitioned_transforms_db", "t0_month", shape);
            ExternalFullStatisticsCollectJob.CollectTask batched = tasks.stream()
                    .filter(t -> t.getPartitionNames().size() > 1).findFirst().orElseThrow();
            // Not identity: each row is tagged with its partition by the CASE once, then grouped by the tag.
            assertContains(batched.getSql(), "__sr_stats_partition_name", "`ts` >=");
        }
    }

    private static void collectUnnests(PlanNode node, List<TableFunctionNode> result) {
        if (node instanceof TableFunctionNode) {
            result.add((TableFunctionNode) node);
        }
        // Other fragments are walked from their own roots.
        if (!(node instanceof ExchangeNode)) {
            node.getChildren().forEach(child -> collectUnnests(child, result));
        }
    }

    // One scan per branch however many columns it has, and the per-column arrays end at the unnest: carried
    // along, every output row would copy the sketches of all the columns.
    @Test
    public void testAggregateShapePlan() throws Exception {
        String saved = Config.connector_table_analyze_collect_sql_shape;
        Config.connector_table_analyze_collect_sql_shape = "agg";
        ConnectContext statsContext = StatisticUtils.buildConnectContext();
        try {
            List<ExternalFullStatisticsCollectJob.CollectTask> tasks = new ArrayList<>();
            tasks.addAll(batchedTasks("partitioned_db", "t1", "agg"));
            tasks.addAll(batchedTasks("partitioned_transforms_db", "t0_month", "agg"));
            Assertions.assertTrue(tasks.stream().anyMatch(t -> t.getPartitionNames().size() > 1));
            int single = tasks.size();
            // P=2: two column branches of one partition.
            tasks.addAll(fullJob("partitioned_transforms_db", "t0_year").buildCollectSQLList(2));
            for (int i = 0; i < tasks.size(); i++) {
                ExternalFullStatisticsCollectJob.CollectTask task = tasks.get(i);
                int branches = i < single ? 1 : 2;
                ExecPlan plan = UtFrameUtils.getPlanAndFragment(statsContext, task.getSql()).second;
                String explain = plan.getExplainString(TExplainLevel.VERBOSE);
                Assertions.assertEquals(branches, countOf(explain, "IcebergScanNode"), explain);
                List<TableFunctionNode> unnests = new ArrayList<>();
                for (PlanFragment fragment : plan.getFragments()) {
                    collectUnnests(fragment.getPlanRoot(), unnests);
                }
                Assertions.assertEquals(branches, unnests.size(), explain);
                // At most the partition name.
                unnests.forEach(n -> Assertions.assertTrue(n.getOuterSlots().size() <= 1, explain));
                List<Type> outputs = plan.getOutputExprs().stream().map(e -> e.getType()).collect(Collectors.toList());
                // The types StatisticResultWriter reads for STATISTIC_EXTERNAL_VERSION.
                Assertions.assertEquals(9, outputs.size());
                for (int k = 0; k < outputs.size(); k++) {
                    boolean isString = k == 1 || k == 2 || k == 5 || k == 7 || k == 8;
                    Assertions.assertEquals(isString, outputs.get(k).isStringType(), k + " " + outputs);
                    Assertions.assertEquals(k == 3 || k == 4 || k == 6, outputs.get(k).isBigint(), k + " " + outputs);
                }
            }
        } finally {
            Config.connector_table_analyze_collect_sql_shape = saved;
        }
    }

    @Test
    public void testNoBatchingAcrossPartitionSpecs() {
        // After partition evolution an older spec's partitions overlap the newer ones', which a CASE over their
        // predicates cannot split row by row: every partition keeps its own query.
        Assertions.assertFalse(IcebergStatsCollectTraits.partitionsSafeToBatch(
                (IcebergTable) table("partitioned_transforms_db", "t0_date_month_identity_evolution")));
        Assertions.assertTrue(IcebergStatsCollectTraits.partitionsSafeToBatch(
                (IcebergTable) table("partitioned_transforms_db", "t0_month")));
        Assertions.assertTrue(IcebergStatsCollectTraits.partitionsSafeToBatch(
                (IcebergTable) table("partitioned_db", "t1")));
    }

    @Test
    public void testBatchingOffWithoutSizes() {
        ExternalFullStatisticsCollectJob job = fullJob("partitioned_db", "t1");
        job.prepareScanBudget(0, 0, 1_000_000, 1);
        // The mock catalog has no row counts: every partition is collected on its own.
        Assertions.assertTrue(job.buildCollectSQLList(1).stream().allMatch(t -> t.getPartitionNames().size() == 1));
    }

    private static TStatisticData statRow(String partition, String column, long rows, String max, String min) {
        TStatisticData data = new TStatisticData();
        data.setPartitionName(partition);
        data.setColumnName(column);
        data.setRowCount(rows);
        data.setDataSize(rows * 8);
        data.setNullCount(0);
        data.setHll("AA".getBytes(StandardCharsets.UTF_8));
        data.setMax(max);
        data.setMin(min);
        return data;
    }

    @Test
    public void testFileUnitMarkersFeedTheNdvEstimate() throws Exception {
        mockSizes(10_000_000, 10_000_000);
        ExternalFullStatisticsCollectJob job = fullJob("unpartitioned_db", "t0");
        job.prepareScanBudget(0, 0, 100_000, 1);
        List<ExternalFullStatisticsCollectJob.CollectTask> tasks = job.buildCollectSQLList(1);
        Assertions.assertEquals(1, tasks.size());
        String sql = tasks.get(0).getSql();
        assertContains(sql, "murmur_hash3_32(`_file`)", "__sr_file_units__0", "IFNULL(SUM(");
        String partition = tasks.get(0).getPartitionName();
        String column = job.columnNames.get(0);

        // The collection query returns the column's merged row (truncated: 100000 of 10M rows) and its marker:
        // 64 units, 21 / 43 in the nested subsets, distinct counts that grow with the units.
        TStatisticData marker = statRow(partition, "__sr_file_units__0", 6400, "64,21,43", "6400");
        marker.setDataSize(2100);
        marker.setNullCount(4300);
        // A real column whose name looks like a marker is still a column: only this query's markers count.
        TStatisticData lookalike = statRow(partition, "__sr_file_units__9", 5, "9", "1");
        new MockUp<StatisticExecutor>() {
            @Mock
            public List<TStatisticData> executeStatisticDQL(ConnectContext context, String s) {
                return Lists.newArrayList(statRow(partition, column, 100_000, "9", "1"), marker, lookalike);
            }
        };
        job.collectStatisticSync(sql, connectContext, newAnalyzeStatus());
        job.estimateSampleNdv(connectContext, newAnalyzeStatus(), 1);
        Assertions.assertTrue(job.getSampleNdvEstimates().get(column) > 6400, job.getSampleNdvEstimates().toString());
        Assertions.assertFalse(job.getSampleNdvEstimates().containsKey("__sr_file_units__9"));
    }

    @Test
    public void testSampleNdvQueryWhenNotFolded() throws Exception {
        String saved = Config.connector_table_analyze_collect_sql_shape;
        Config.connector_table_analyze_collect_sql_shape = "cte";
        try {
            mockSizes(10_000_000, 10_000_000);
            ExternalFullStatisticsCollectJob job = fullJob("unpartitioned_db", "t0");
            job.prepareScanBudget(0, 0, 100_000, 1);
            List<ExternalFullStatisticsCollectJob.CollectTask> tasks = job.buildCollectSQLList(1);
            String partition = tasks.get(0).getPartitionName();
            String column = job.columnNames.get(0);
            new MockUp<StatisticExecutor>() {
                @Mock
                public List<TStatisticData> executeStatisticDQL(ConnectContext context, String s) {
                    return Lists.newArrayList(statRow(partition, column, 100_000, "9", "1"));
                }
            };
            for (ExternalFullStatisticsCollectJob.CollectTask task : tasks) {
                job.collectStatisticSync(task.getSql(), connectContext, newAnalyzeStatus());
            }
            // The separate NDV query: units, third, two thirds, then {merged, third, twoThirds, perUnitSum} per
            // statable column.
            int statable = (int) job.columnTypes.stream().filter(t -> t.canStatistic() && !t.isCollectionType())
                    .count();
            StringBuilder row = new StringBuilder("[64, 21, 43");
            for (int i = 0; i < statable; i++) {
                row.append(", 6400, 2100, 4300, 6400");
            }
            row.append("]");
            JsonArray json = JsonParser.parseString(row.toString()).getAsJsonArray();
            String[] seen = new String[1];
            new MockUp<ExternalFullStatisticsCollectJob>() {
                @Mock
                public List<JsonArray> executeRepoDQL(ConnectContext context, String s) {
                    seen[0] = s;
                    return List.of(json);
                }
            };
            job.estimateSampleNdv(connectContext, newAnalyzeStatus(), 1);
            // Same for the separate NDV query: the three sketch fields must be cardinalities.
            Assertions.assertEquals(3 * statable, countOf(seen[0], "hll_cardinality(hll_union_agg("), seen[0]);
            Assertions.assertFalse(seen[0].contains(" hll_union_agg("), seen[0]);
            Assertions.assertTrue(job.getSampleNdvEstimates().get(column) > 6400,
                    job.getSampleNdvEstimates().toString());
        } finally {
            Config.connector_table_analyze_collect_sql_shape = saved;
        }
    }

    private static AnalyzeStatus newAnalyzeStatus() {
        return new NativeAnalyzeStatus(1L, 1L, 1L, List.of(), StatsConstants.AnalyzeType.FULL,
                StatsConstants.ScheduleType.ONCE, Maps.newHashMap(), LocalDateTime.now());
    }

    // {column, regRows, regNulls, regPartitions, regNdv, perPartitionNdvSum, thirdNdv, thirdCount,
    //  twoThirdsNdv, twoThirdsCount, outRows, outNulls, allNdv}
    private static JsonArray strataRow(String column) {
        return JsonParser.parseString("[\"" + column + "\", 200, 20, 2, 50, 60, 30, 1, 40, 1, 500, 100, 60]")
                .getAsJsonArray();
    }

    private static ExternalSampleStatisticsCollectJob sampleJob(List<String> sampled, List<String> all) {
        Table table = table("partitioned_db", "t1");
        return new ExternalSampleStatisticsCollectJob(CATALOG, db("partitioned_db"), table, sampled,
                columnsOf(table), typesOf(table), StatsConstants.AnalyzeType.SAMPLE,
                StatsConstants.ScheduleType.ONCE, Maps.newHashMap(), all);
    }

    // The strata read the rows under the names they were written under: a long name hashed, a NULL value spelled out.
    @Test
    public void testStrataSqlUsesStoredPartitionNames() {
        String longName = "p=" + "x".repeat(StatisticUtils.EXTERNAL_PARTITION_NAME_PK_MAX_BYTES);
        ExternalSampleStatisticsCollectJob job = sampleJob(List.of("r0", longName), List.of("r0", longName));
        job.setStrata(List.of(longName), new ExternalSampleStatisticsCollectJob.PartitionSizes(
                Map.of("r0", 100L, longName, 500L), true));
        String sql = job.buildStrataSQL(List.of(job.columnNames.get(0)));
        String hashed = StatisticUtils.toStoredPartitionName(longName);
        assertContains(sql, "partition_name IN ('" + hashed + "')");
        assertContains(sql, "partition_name IN ('r0', '" + hashed + "')");
        Assertions.assertFalse(sql.contains(longName), sql);

        Table hiveTable = connectContext.getGlobalStateMgr().getMetadataMgr().getTable(connectContext, "hive0",
                "partitioned_db", "t1");
        Database hiveDb = connectContext.getGlobalStateMgr().getMetadataMgr().getDb(connectContext, "hive0",
                "partitioned_db");
        List<String> partitions = List.of("par_col=0", "par_col=__HIVE_DEFAULT_PARTITION__");
        ExternalSampleStatisticsCollectJob hiveJob = new ExternalSampleStatisticsCollectJob("hive0", hiveDb,
                hiveTable, partitions, columnsOf(hiveTable), typesOf(hiveTable), StatsConstants.AnalyzeType.SAMPLE,
                StatsConstants.ScheduleType.ONCE, Maps.newHashMap(), partitions);
        assertContains(hiveJob.buildStrataSQL(List.of(hiveJob.columnNames.get(0))),
                "partition_name IN ('par_col=0', 'par_col=NULL')");
    }

    @Test
    public void testStratifiedEstimate() throws Exception {
        List<String> all = List.of("r0", "r1", "r2", "r3", "o");
        ExternalSampleStatisticsCollectJob job = sampleJob(List.of("r0", "r1", "o"), all);
        Map<String, Long> sizes = new HashMap<>();
        all.forEach(p -> sizes.put(p, p.equals("o") ? 500L : 100L));
        job.setStrata(List.of("o"), new ExternalSampleStatisticsCollectJob.PartitionSizes(sizes, true));
        Assertions.assertEquals(List.of("o"), job.getOutlierPartitions());
        String column = job.columnNames.get(0);
        String strataSql = job.buildStrataSQL(List.of(column));
        assertContains(strataSql, "partition_name IN ('o')");
        // Every sketch field comes back as a cardinality: the estimates parse them as numbers.
        Assertions.assertEquals(4, countOf(strataSql, "hll_cardinality(hll_union_agg("), strataSql);
        Assertions.assertFalse(strataSql.contains(", hll_union_agg("), strataSql);

        new MockUp<ExternalFullStatisticsCollectJob>() {
            @Mock
            public List<JsonArray> executeRepoDQL(ConnectContext context, String s) {
                return List.of(strataRow(column));
            }
        };
        // The outlier was not collected (a tolerated failure): no estimate.
        job.collectedPartitionsByColumn.put(column, Set.of("r0", "r1"));
        job.estimateStrata(connectContext, newAnalyzeStatus(), List.of(column), List.of(job.columnTypes.get(0)), 1);
        Assertions.assertTrue(job.getSampleEstimates().isEmpty());

        job.collectedPartitionsByColumn.put(column, Set.of("r0", "r1", "o"));
        job.estimateStrata(connectContext, newAnalyzeStatus(), List.of(column), List.of(job.columnTypes.get(0)), 1);
        ExternalSampleEstimate estimate = job.getSampleEstimates().get(column);
        // rows = 400 regular (metadata) + 500 outlier; nulls = 10% of 400 + 100.
        Assertions.assertEquals(900, estimate.rowCount(), 1e-6);
        Assertions.assertEquals(140, estimate.nullCount(), 1e-6);
        Assertions.assertTrue(estimate.ndv() >= 60);
    }

    @Test
    public void testStratifiedEstimateSkippedForUnscaledOutlierBytes() throws Exception {
        List<String> all = List.of("r0", "r1", "r2", "o");
        ExternalSampleStatisticsCollectJob job = sampleJob(List.of("r0", "o"), all);
        Map<String, Long> sizes = new HashMap<>();
        all.forEach(p -> sizes.put(p, 1000L));
        job.setStrata(List.of("o"), new ExternalSampleStatisticsCollectJob.PartitionSizes(sizes, false));
        // A rows cap is active and no partition has a total row count: the outlier's read may stay unscaled.
        new MockUp<IcebergPartitionTraits>() {
            @Mock
            public Map<String, Long> getPartitionRowCounts(List<String> names) {
                return Map.of();
            }
        };
        job.prepareScanBudget(0, 0, 1000, 1);
        String column = job.columnNames.get(0);
        job.collectedPartitionsByColumn.put(column, Set.of("r0", "o"));
        job.estimateStrata(connectContext, newAnalyzeStatus(), List.of(column), List.of(job.columnTypes.get(0)), 1);
        Assertions.assertTrue(job.getSampleEstimates().isEmpty());
    }

    @Test
    public void testResolvePartitionSizes() {
        Table table = table("partitioned_db", "t1");
        List<String> names = List.of("a", "b");
        // Exact rows for every partition.
        mockSizes(100, 100);
        ExternalSampleStatisticsCollectJob.PartitionSizes sizes =
                ExternalSampleStatisticsCollectJob.resolvePartitionSizes(table, names);
        Assertions.assertTrue(sizes.rows());
        Assertions.assertEquals(100L, sizes.sizes().get("a"));
        // Deletes: live rows are a lower bound, so bytes size the strata.
        mockSizes(100, 150);
        sizes = ExternalSampleStatisticsCollectJob.resolvePartitionSizes(table, names);
        Assertions.assertFalse(sizes.rows());
        Assertions.assertEquals(10L, sizes.sizes().get("a"));
        // Nothing known: no strata.
        new MockUp<IcebergPartitionTraits>() {
            @Mock
            public Map<String, Long> getPartitionRowCounts(List<String> n) {
                return Map.of();
            }

            @Mock
            public Map<String, long[]> getPartitionScanSizes(List<String> n) {
                return Map.of();
            }
        };
        Assertions.assertNull(ExternalSampleStatisticsCollectJob.resolvePartitionSizes(table, names));
    }

    @Test
    public void testSampleJobPicksOutliers() {
        Table table = table("partitioned_db", "t1");
        List<String> partitions = ConnectorPartitionTraits.build(table).getPartitionNames();
        Assertions.assertTrue(partitions.size() >= 3, partitions.toString());
        String big = partitions.get(0);
        new MockUp<IcebergPartitionTraits>() {
            @Mock
            public Map<String, Long> getPartitionRowCounts(List<String> names) {
                Map<String, Long> result = new HashMap<>();
                names.forEach(n -> result.put(n, n.equals(big) ? 1000L : 10L));
                return result;
            }

            @Mock
            public Map<String, long[]> getPartitionScanSizes(List<String> names) {
                Map<String, long[]> result = new HashMap<>();
                names.forEach(n -> result.put(n, new long[] {1, 10, n.equals(big) ? 1000L : 10L}));
                return result;
            }
        };
        int savedSize = Config.statistic_sample_collect_partition_size;
        double savedRatio = Config.connector_table_analyze_sample_outlier_budget_ratio;
        try {
            Config.statistic_sample_collect_partition_size = partitions.size() - 1;
            // A budget large enough for the big partition: it is read as its own stratum.
            Config.connector_table_analyze_sample_outlier_budget_ratio = 100;
            Map<String, String> properties = Maps.newHashMap();
            properties.put(StatsConstants.EXTERNAL_ANALYZE_SCAN_ROWS_CAP, "100000");
            ExternalSampleStatisticsCollectJob job = (ExternalSampleStatisticsCollectJob)
                    StatisticsCollectJobFactory.buildExternalStatisticsCollectJob(CATALOG, db("partitioned_db"),
                            table, null, columnsOf(table), StatsConstants.AnalyzeType.SAMPLE,
                            StatsConstants.ScheduleType.ONCE, properties);
            Assertions.assertEquals(List.of(big), job.getOutlierPartitions());
            Assertions.assertTrue(job.getSampledPartitionsHashValue().size() == partitions.size() - 1);
        } finally {
            Config.statistic_sample_collect_partition_size = savedSize;
            Config.connector_table_analyze_sample_outlier_budget_ratio = savedRatio;
        }
    }

    @Test
    public void testIcebergPartitionScanSizes() {
        Table table = table("partitioned_db", "t1");
        new MockUp<IcebergPartitionTraits>() {
            @Mock
            public List<PartitionInfo> getPartitions(List<String> names) {
                List<PartitionInfo> result = new ArrayList<>();
                for (String name : names) {
                    Partition partition = new Partition(1L);
                    if (!name.equals("unknown")) {
                        partition.setDataFileCount(2);
                        partition.setDataFileSizeInBytes(300);
                        partition.setRecordCount(40);
                    }
                    result.add(partition);
                }
                return result;
            }
        };
        Map<String, long[]> sizes = ConnectorPartitionTraits.build(table).getPartitionScanSizes(
                List.of("a", "unknown"));
        Assertions.assertArrayEquals(new long[] {2, 300, 40}, sizes.get("a"));
        Assertions.assertFalse(sizes.containsKey("unknown"));
    }

    @Test
    public void testColumnStatsMetaEstimates() {
        ColumnStatsMeta meta = new ColumnStatsMeta("c1", StatsConstants.AnalyzeType.FULL, LocalDateTime.now());
        meta.setSampleNdvEstimate(12.5);
        Assertions.assertTrue(meta.simpleString(true).contains("sample_ndv_estimate=13"), meta.simpleString(true));
        meta.setSampleRowCountEstimate(1000);
        meta.setSampleNullCountEstimate(10);
        Assertions.assertEquals(12.5, meta.getSampleNdvEstimate());
        Assertions.assertEquals(1000, meta.getSampleRowCountEstimate());
        Assertions.assertEquals(10, meta.getSampleNullCountEstimate());
        Assertions.assertTrue(meta.simpleString(true).contains("1000"), meta.simpleString(true));
        Assertions.assertEquals(new ExternalSampleEstimate(1, 2, 3), new ExternalSampleEstimate(1, 2, 3));
    }

    private static File newFolder(File root, String... subDirs) throws IOException {
        File result = new File(root, String.join("/", subDirs));
        if (!result.mkdirs()) {
            throw new IOException("Couldn't create folders " + root);
        }
        return result;
    }
}
