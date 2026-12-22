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
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.DeltaLakeTable;
import com.starrocks.common.DdlException;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.connector.metastore.MetastoreTable;
import com.starrocks.connector.partitiontraits.DeltaLakePartitionTraits;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.analyzer.AnalyzeStmtAnalyzer;
import com.starrocks.sql.plan.PlanTestNoneDBBase;
import com.starrocks.thrift.TStatisticData;
import com.starrocks.type.IntegerType;
import com.starrocks.type.StringType;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;

// Bounded-cost ANALYZE on an unpartitioned Delta Lake table: a truncated scan extrapolates its row count back
// to the log's total row count and estimates NDV over file units, like Iceberg.
public class ExternalStatsDeltaTest extends PlanTestNoneDBBase {
    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestNoneDBBase.beforeClass();
    }

    private static DeltaLakeTable deltaTable() {
        Column filePath = new Column(DeltaLakeTable.FILE_PATH, StringType.STRING, true);
        filePath.setIsHidden(true);
        List<Column> columns = Lists.newArrayList(new Column("id", IntegerType.INT, true), filePath);
        DeltaLakeTable table = new DeltaLakeTable(1L, "delta0", "delta_db", "t0", columns, Lists.newArrayList(),
                null, null, new MetastoreTable("delta_db", "t0", "s3://bucket/delta/t0", 0)) {
            @Override
            public String getUUID() {
                return "delta0.delta_db.t0.uuid";
            }
        };
        return table;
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

    private static AnalyzeStatus newAnalyzeStatus() {
        return new NativeAnalyzeStatus(1L, 1L, 1L, List.of(), StatsConstants.AnalyzeType.FULL,
                StatsConstants.ScheduleType.ONCE, Maps.newHashMap(), LocalDateTime.now());
    }

    @Test
    public void testHistogramAnalyzeSupportedForDelta() {
        Assertions.assertTrue(AnalyzeStmtAnalyzer.isSupportedHistogramAnalyzeTableType(deltaTable()));
    }

    @Test
    public void testUnpartitionedDeltaNameIsNormalizedLikeOtherConnectors() {
        Assertions.assertEquals("''",
                ExternalFullStatisticsCollectJob.partitionNameLiteral(deltaTable(), "t0", Set.of()));
    }

    private static ExternalFullStatisticsCollectJob deltaJob() {
        return new ExternalFullStatisticsCollectJob("delta0", new Database(1, "delta_db"), deltaTable(), List.of("t0"),
                List.of("id"), List.of(IntegerType.INT), StatsConstants.AnalyzeType.FULL,
                StatsConstants.ScheduleType.ONCE, Maps.newHashMap());
    }

    private static void mockDeltaTotals(long rows) {
        new MockUp<DeltaLakePartitionTraits>() {
            @Mock
            public Map<String, Long> getPartitionRowCounts(List<String> names, long maxFiles, long deadlineMillis,
                                                           BooleanSupplier cancelled) {
                Map<String, Long> counts = new HashMap<>();
                counts.put("t0", rows);
                return counts;
            }
        };
    }

    @Test
    public void testTruncatedDeltaScanExtrapolatesRowCountAndNdV() throws Exception {
        mockDeltaTotals(1_000_000L);
        ExternalFullStatisticsCollectJob job = deltaJob();
        job.prepareScanBudget(0, 0, 100_000, 1);
        List<ExternalFullStatisticsCollectJob.CollectTask> tasks = job.buildCollectSQLList(1);
        Assertions.assertEquals(1, tasks.size());
        String sql = tasks.get(0).getSql();
        // The collection query stays a plain aggregation for Delta; the file-bucket aggregation is Iceberg-only.
        Assertions.assertFalse(sql.contains("murmur_hash3_32(`_file`)"), sql);
        Assertions.assertFalse(sql.contains("__sr_file_units__"), sql);

        // 100,000 of 1,000,000 rows scanned. A non-Iceberg connector stores the normalized (empty) partition name
        // of an unpartitioned table.
        TStatisticData columnRow = statRow("", "id", 100_000, "100", "1");
        columnRow.setDataSize(800);
        columnRow.setNullCount(5);
        new MockUp<StatisticExecutor>() {
            @Mock
            public List<TStatisticData> executeStatisticDQL(ConnectContext context, String s) {
                return Lists.newArrayList(columnRow);
            }
        };
        job.collectStatisticSync(sql, connectContext, newAnalyzeStatus());

        List<String> sqlBuffer = Deencapsulation.getField(job, "sqlBuffer");
        Assertions.assertEquals(1, sqlBuffer.size());
        String row = sqlBuffer.get(0);
        Assertions.assertTrue(row.contains("'', 'id', 'delta0', 'delta_db', 't0', 1000000, 8000,"), row);
        Assertions.assertTrue(row.contains(", 50, "), row);

        String[] seenSql = new String[1];
        JsonArray ndvRow = JsonParser.parseString("[64, 21, 43, 6400, 2100, 4300, 6400]").getAsJsonArray();
        new MockUp<ExternalFullStatisticsCollectJob>() {
            @Mock
            public List<JsonArray> executeRepoDQL(ConnectContext context, String s) {
                seenSql[0] = s;
                return List.of(ndvRow);
            }
        };
        job.estimateSampleNdv(connectContext, newAnalyzeStatus(), 1);
        Assertions.assertTrue(seenSql[0].contains("murmur_hash3_32(`_file`)"), seenSql[0]);
        Double ndv = job.getSampleNdvEstimates().get("id");
        Assertions.assertNotNull(ndv);
        Assertions.assertTrue(ndv > 6400, job.getSampleNdvEstimates().toString());
    }

    @Test
    public void testSnapshotChangeFailsThePartitionQueryBeforeRecording() throws Exception {
        mockDeltaTotals(1_000_000L);
        ExternalFullStatisticsCollectJob job = new ExternalFullStatisticsCollectJob("delta0",
                new Database(1, "delta_db"), deltaTable(), List.of("t0"), List.of("id"), List.of(IntegerType.INT),
                StatsConstants.AnalyzeType.FULL, StatsConstants.ScheduleType.ONCE, Maps.newHashMap()) {
            @Override
            protected Long expectedDeltaSnapshotVersion() {
                return 1L;
            }

            @Override
            protected Long currentDeltaSnapshotVersion() {
                return 2L;
            }
        };
        job.prepareScanBudget(0, 0, 100_000, 1);
        String sql = job.buildCollectSQLList(1).get(0).getSql();
        new MockUp<StatisticExecutor>() {
            @Mock
            public List<TStatisticData> executeStatisticDQL(ConnectContext context, String s) {
                return Lists.newArrayList(statRow("", "id", 100_000, "100", "1"));
            }
        };
        Assertions.assertThrows(DdlException.class,
                () -> job.collectStatisticSync(sql, connectContext, newAnalyzeStatus()));
        List<String> sqlBuffer = Deencapsulation.getField(job, "sqlBuffer");
        Assertions.assertTrue(sqlBuffer.isEmpty(), sqlBuffer.toString());
    }

    @Test
    public void testEmptySampleOfNonEmptyPartitionFails() throws Exception {
        mockDeltaTotals(1_000_000L);
        ExternalFullStatisticsCollectJob job = deltaJob();
        job.prepareScanBudget(0, 0, 100_000, 1);
        String sql = job.buildCollectSQLList(1).get(0).getSql();
        new MockUp<StatisticExecutor>() {
            @Mock
            public List<TStatisticData> executeStatisticDQL(ConnectContext context, String s) {
                return Lists.newArrayList(statRow("", "id", 0, "100", "1"));
            }
        };
        Assertions.assertThrows(DdlException.class,
                () -> job.collectStatisticSync(sql, connectContext, newAnalyzeStatus()));
        List<String> sqlBuffer = Deencapsulation.getField(job, "sqlBuffer");
        Assertions.assertTrue(sqlBuffer.isEmpty(), sqlBuffer.toString());
    }
}
