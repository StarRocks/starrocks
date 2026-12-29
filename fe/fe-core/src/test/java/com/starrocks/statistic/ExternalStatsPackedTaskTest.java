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

import com.google.common.collect.Maps;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.connector.partitiontraits.IcebergPartitionTraits;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.plan.ConnectorPlanTestBase;
import com.starrocks.sql.plan.PlanTestNoneDBBase;
import com.starrocks.thrift.TStatisticData;
import com.starrocks.type.IntegerType;
import com.starrocks.type.Type;
import mockit.Mock;
import mockit.MockUp;
import org.apache.commons.lang3.StringUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

// Several collection tasks run as one query: which tasks go together, and what a failure of the query costs.
public class ExternalStatsPackedTaskTest extends PlanTestNoneDBBase {
    private static final String CATALOG = "iceberg0";
    private static final String DB = "partitioned_transforms_db";
    private static final String TABLE = "t0_year";

    @TempDir
    public static File temp;

    private String savedShape;

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestNoneDBBase.beforeClass();
        ConnectorPlanTestBase.mockAllCatalogs(connectContext, temp.toURI().toString());
    }

    @BeforeEach
    public void saveShape() {
        savedShape = Config.connector_table_analyze_collect_sql_shape;
        Config.connector_table_analyze_collect_sql_shape = "agg";
    }

    @AfterEach
    public void restoreShape() {
        Config.connector_table_analyze_collect_sql_shape = savedShape;
    }

    // Records the queries; the ones holding a partition's literal in `bad` fail, packed or not.
    private static class RecordingJob extends ExternalFullStatisticsCollectJob {
        private final List<String> queries = new ArrayList<>();
        private final List<Integer> dops = new ArrayList<>();
        private String bad = null;
        private boolean failPacked = false;

        RecordingJob(Database db, Table table, List<String> partitions) {
            super(CATALOG, db, table, partitions, List.of("id", "data", "ts"),
                    Stream.of("id", "data", "ts").map(c -> table.getColumn(c).getType())
                            .collect(Collectors.toList()),
                    StatsConstants.AnalyzeType.FULL, StatsConstants.ScheduleType.ONCE, Maps.newHashMap());
        }

        @Override
        public void collectStatisticSync(String sql, ConnectContext context, AnalyzeStatus analyzeStatus)
                throws Exception {
            queries.add(sql);
            dops.add(context.getSessionVariable().getPipelineDop());
            if ((bad != null && sql.contains(bad)) || (failPacked && partitionsOf(sql) > 1)) {
                throw new RuntimeException("file not found");
            }
        }

        @Override
        protected void flushInsertStatisticsData(ConnectContext context, boolean force) {
        }
    }

    private static long partitionsOf(String sql) {
        return Pattern.compile("'(ts_year=\\d+)' AS __sr_stats_name").matcher(sql).results()
                .map(m -> m.group(1)).distinct().count();
    }

    private static RecordingJob newJob() {
        Database db = connectContext.getGlobalStateMgr().getMetadataMgr().getDb(connectContext, CATALOG, DB);
        Table table = connectContext.getGlobalStateMgr().getMetadataMgr().getTable(connectContext, CATALOG, DB, TABLE);
        List<String> partitions = ((ExternalFullStatisticsCollectJob) StatisticsCollectJobFactory
                .buildExternalStatisticsCollectJob(CATALOG, db, table, null, List.of("id"),
                        StatsConstants.AnalyzeType.FULL, StatsConstants.ScheduleType.ONCE, Maps.newHashMap()))
                .getPartitionNames();
        return new RecordingJob(db, table, partitions);
    }

    private static void mockSizes(boolean equalityDeletes) {
        new MockUp<IcebergPartitionTraits>() {
            @Mock
            public Map<String, long[]> getPartitionScanSizes(List<String> names) {
                Map<String, long[]> result = new HashMap<>();
                names.forEach(n -> result.put(n, new long[] {1, 10, 1000}));
                return result;
            }

            @Mock
            public boolean readsEqualityDeletes() {
                return equalityDeletes;
            }
        };
    }

    private static AnalyzeStatus newStatus() {
        return new NativeAnalyzeStatus(1L, 1L, 1L, List.of(), StatsConstants.AnalyzeType.FULL,
                StatsConstants.ScheduleType.ONCE, Maps.newHashMap(), LocalDateTime.now());
    }

    private static long run(RecordingJob job, int parallelism) throws Exception {
        List<ExternalFullStatisticsCollectJob.CollectTask> tasks = job.buildCollectSQLList(parallelism);
        return job.executeCollectSQLList(tasks, connectContext, newStatus(), 0, tasks.size(), parallelism);
    }

    @Test
    public void testPackedQueryCoversEveryPartition() throws Exception {
        mockSizes(false);
        RecordingJob job = newJob();
        int partitions = job.getPartitionNames().size();
        Assertions.assertTrue(partitions > 1);

        // As many branches as partitions: one branch each, all columns in it.
        Assertions.assertEquals(partitions, run(job, partitions));
        Assertions.assertEquals(1, job.queries.size());
        Assertions.assertEquals(partitions, StringUtils.countMatches(job.queries.get(0), "unnest("));
        Assertions.assertEquals(partitions, partitionsOf(job.queries.get(0)));
        Assertions.assertEquals(1, job.dops.get(0));
        for (String column : List.of("id", "data", "ts")) {
            Assertions.assertEquals(partitions, job.collectedPartitionsByColumn.get(column).size());
        }

        // Spare branches split the columns.
        job = newJob();
        run(job, partitions * 3);
        Assertions.assertEquals(1, job.queries.size());
        Assertions.assertEquals(partitions * 3, StringUtils.countMatches(job.queries.get(0), "unnest("));

        // A scan cap samples files per scan, so columns are not split then.
        job = newJob();
        job.prepareScanBudget(0, 1000, 0, 1L);
        run(job, partitions * 8);
        Assertions.assertEquals(partitions, StringUtils.countMatches(job.queries.get(0), "unnest("));
        // Few branches run with a higher dop, up to the limit.
        Assertions.assertEquals(Config.connector_table_analyze_branch_pipeline_dop_limit, job.dops.get(0));

        // No parallelism: one query per partition, in the order of the partitions.
        job = newJob();
        run(job, 1);
        Assertions.assertEquals(job.buildCollectSQLList(1).toString(), job.queries.toString());
    }

    @Test
    public void testNotPacked() throws Exception {
        mockSizes(true);
        RecordingJob job = newJob();
        run(job, 16);
        Assertions.assertEquals(job.getPartitionNames().size(), job.queries.size());

        // One partition per query was asked for.
        mockSizes(false);
        int partitionsPerQuery = Config.connector_table_analyze_partitions_per_query;
        Config.connector_table_analyze_partitions_per_query = 1;
        try {
            job = newJob();
            run(job, 16);
            Assertions.assertEquals(job.getPartitionNames().size(), job.queries.size());
        } finally {
            Config.connector_table_analyze_partitions_per_query = partitionsPerQuery;
        }

        Config.connector_table_analyze_collect_sql_shape = "cte";
        job = newJob();
        run(job, 16);
        Assertions.assertEquals(job.getPartitionNames().size(), job.queries.size());
    }

    @Test
    public void testFailedPackFallsBackToItsTasks() throws Exception {
        mockSizes(false);
        // Nothing wrong with any partition: the job loses nothing and reports no failure.
        RecordingJob job = newJob();
        int partitions = job.getPartitionNames().size();
        job.failPacked = true;
        Assertions.assertEquals(partitions, run(job, partitions));
        Assertions.assertEquals(partitions + 1, job.queries.size());
        Assertions.assertFalse(job.hasToleratedFailures());
        Assertions.assertEquals(partitions, job.collectedPartitionsByColumn.get("id").size());

        // Two packs failed: the job stops packing.
        run(job, partitions);
        job.queries.clear();
        run(job, partitions);
        Assertions.assertEquals(partitions, job.queries.size());

        // One bad partition is one failed task out of the total, not a whole pack.
        RecordingJob badJob = newJob();
        badJob.bad = "'" + badJob.getPartitionNames().get(0) + "' AS";
        List<ExternalFullStatisticsCollectJob.CollectTask> tasks = badJob.buildCollectSQLList(partitions);
        Assertions.assertEquals(partitions - 1,
                badJob.executeCollectSQLList(tasks, connectContext, newStatus(), 0, 100, partitions));
        Assertions.assertTrue(badJob.hasToleratedFailures());
        Assertions.assertEquals(partitions - 1, badJob.collectedPartitionsByColumn.get("id").size());
    }

    // The rows a packed query had buffered before it failed must not be written next to the ones its tasks collect.
    @Test
    public void testFailedPackLeavesNoRows() throws Exception {
        mockSizes(false);
        List<Integer> buffered = new ArrayList<>();
        ExternalFullStatisticsCollectJob job = new ExternalFullStatisticsCollectJob(CATALOG, newJob().getDb(),
                newJob().getTable(), newJob().getPartitionNames(), List.of("id"), List.of(IntegerType.INT),
                StatsConstants.AnalyzeType.FULL, StatsConstants.ScheduleType.ONCE, Maps.newHashMap()) {
            @Override
            protected void flushInsertStatisticsData(ConnectContext context, boolean force) {
                buffered.add(bufferedRowCount());
            }
        };
        int partitions = job.getPartitionNames().size();
        new MockUp<StatisticExecutor>() {
            @Mock
            public List<TStatisticData> executeStatisticDQL(ConnectContext context, String sql) {
                List<TStatisticData> rows = new ArrayList<>();
                for (int i = 0; i < partitionsOf(sql); i++) {
                    TStatisticData row = new TStatisticData();
                    row.setPartitionName("p" + i);
                    row.setColumnName("id");
                    row.setRowCount(1);
                    row.setDataSize(1);
                    row.setNullCount(0);
                    row.setHll("00".getBytes());
                    row.setMax("1");
                    row.setMin("1");
                    rows.add(row);
                }
                if (rows.size() > 1) {
                    rows.add(null);
                }
                return rows;
            }
        };
        List<ExternalFullStatisticsCollectJob.CollectTask> tasks = job.buildCollectSQLList(partitions);
        job.executeCollectSQLList(tasks, connectContext, newStatus(), 0, tasks.size(), partitions);
        List<Integer> expected = new ArrayList<>();
        for (int i = 1; i <= partitions; i++) {
            expected.add(i);
        }
        Assertions.assertEquals(expected, buffered);
    }

    private static ExternalFullStatisticsCollectJob.CollectTask task(String partition, int columns) {
        List<String> names = new ArrayList<>();
        List<Type> types = new ArrayList<>();
        for (int i = 0; i < columns; i++) {
            names.add("c" + i);
            types.add(IntegerType.INT);
        }
        return new ExternalFullStatisticsCollectJob.CollectTask(partition, names, partition).packable(types);
    }

    private static List<List<String>> pack(int columns, int parallelism, long rowsCap, long... rows) {
        List<ExternalFullStatisticsCollectJob.CollectTask> tasks = new ArrayList<>();
        Map<String, long[]> sizes = new HashMap<>();
        for (int i = 0; i < rows.length; i++) {
            tasks.add(task("p" + i, columns));
            if (rows[i] >= 0) {
                sizes.put("p" + i, new long[] {1, 1, rows[i]});
            }
        }
        return ExternalFullStatisticsCollectJob.packTasks(tasks, sizes, parallelism, rowsCap).stream()
                .map(p -> p.stream().map(ExternalFullStatisticsCollectJob.CollectTask::getSql)
                        .collect(Collectors.toList()))
                .collect(Collectors.toList());
    }

    @Test
    public void testPackTasks() {
        long m = 1_000_000L;
        // At most `parallelism` tasks each; no packing without parallelism.
        Assertions.assertEquals(List.of(List.of("p0", "p1"), List.of("p2")), pack(10, 2, 0, m, m, m));
        Assertions.assertEquals(List.of(List.of("p0"), List.of("p1"), List.of("p2")), pack(10, 1, 0, 3, 2, 1));
        // A big partition does not share a query with much smaller ones; below 1M rows the size does not matter.
        Assertions.assertEquals(List.of(List.of("p1"), List.of("p3", "p0"), List.of("p2", "p4")),
                pack(10, 16, 0, 5 * m, 100 * m, 10, 8 * m, m));
        // Under a rows cap every scan is bounded, whatever the partition holds.
        Assertions.assertEquals(List.of(List.of("p0", "p1")), pack(10, 16, m, 100 * m, 5 * m));
        // Unknown sizes go alone, first.
        Assertions.assertEquals(List.of(List.of("p2"), List.of("p0", "p1")), pack(10, 16, 0, m, m, -1));
        // A task takes one branch per 16 columns: 23 columns take two, and 500 more than there are.
        Assertions.assertEquals(List.of(List.of("p0", "p1"), List.of("p2")), pack(23, 4, 0, m, m, m));
        Assertions.assertEquals(List.of(List.of("p0"), List.of("p1")), pack(500, 16, 0, m, m));
        // Bounded cells.
        Assertions.assertEquals(List.of(List.of("p0", "p1"), List.of("p2")),
                pack(10, 16, 0, 1000 * m, 1000 * m, 1000 * m));
    }

    // Tasks that already batch small partitions: the result has a row per partition and column, all of them in the
    // FE at once.
    @Test
    public void testPackTasksBoundsResultRows() {
        long buffer = Config.statistic_full_collect_buffer;
        try {
            // 20MB hold 620 rows of 33KB.
            Config.statistic_full_collect_buffer = 20L * 1024 * 1024;
            Assertions.assertEquals(List.of(2), packBatched(19));
            Assertions.assertEquals(List.of(1, 1), packBatched(20));
            Config.statistic_full_collect_buffer = 1;
            Assertions.assertEquals(List.of(1, 1), packBatched(1));
            // A large buffer does not lift the limit.
            Config.statistic_full_collect_buffer = Long.MAX_VALUE;
            Assertions.assertEquals(List.of(2), packBatched(128));
            Assertions.assertEquals(List.of(1, 1), packBatched(129));
        } finally {
            Config.statistic_full_collect_buffer = buffer;
        }
    }

    // A task that may not be packed, such as one answered from metadata, was generated first and still runs first:
    // the failure of a scan aborts a small job, and must not take that task with it.
    @Test
    public void testUnpackableTaskRunsBeforeFailingScan() throws Exception {
        mockSizes(false);
        RecordingJob job = newJob();
        int partitions = job.getPartitionNames().size();
        job.bad = "'" + job.getPartitionNames().get(0) + "' AS";
        List<ExternalFullStatisticsCollectJob.CollectTask> tasks = new ArrayList<>();
        tasks.add(new ExternalFullStatisticsCollectJob.CollectTask(job.getPartitionNames(), List.of("ts"),
                "from metadata"));
        tasks.addAll(job.buildCollectSQLList(partitions));
        Assertions.assertThrows(Exception.class, () -> job.executeCollectSQLList(tasks, connectContext, newStatus(), 0,
                tasks.size(), partitions));
        Assertions.assertEquals("from metadata", job.queries.get(0));
        Assertions.assertEquals(partitions, job.collectedPartitionsByColumn.get("ts").size());
    }

    private static List<Integer> packBatched(int columns) {
        List<ExternalFullStatisticsCollectJob.CollectTask> tasks = new ArrayList<>();
        Map<String, long[]> sizes = new HashMap<>();
        for (int t = 0; t < 2; t++) {
            List<String> partitions = new ArrayList<>();
            for (int i = 0; i < 16; i++) {
                partitions.add("p" + t + "_" + i);
                sizes.put(partitions.get(i), new long[] {1, 1, 1});
            }
            tasks.add(new ExternalFullStatisticsCollectJob.CollectTask(partitions,
                    task("p", columns).getColumnNames(), "").packable(Collections.nCopies(columns, IntegerType.INT)));
        }
        return ExternalFullStatisticsCollectJob.packTasks(tasks, sizes, 64, 0).stream().map(List::size)
                .collect(Collectors.toList());
    }
}
