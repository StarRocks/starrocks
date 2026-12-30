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

package com.starrocks.connector.delta;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.starrocks.catalog.Column;
import com.starrocks.common.Config;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.Statistics;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

// The Delta file-level statistics under the accept protocol: the count uses only the conjuncts it accepts (partition
// conjuncts the kernel keeps whole partitions with, data comparisons interpolated by each file's min/max), reports
// exactly those, and counts again by partition when a file has no min/max to interpolate by.
public class DeltaLakeAcceptProtocolTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static String path;

    private long budget;

    // dt = 'a': 100 rows with id 0..99 and d 2025-01-01..10; 100 rows with id 100..199 (10 NULL) and
    //           d 2025-02-01..10
    // dt = 'b': 50 rows with id 0..49 and d 2025-01-01..10
    // dt = 'c': 30 rows, no min/max of id or d
    @BeforeAll
    public static void buildTable() throws Exception {
        File dir = Files.createTempDirectory("delta_accept").toFile();
        File log = new File(dir, "_delta_log");
        Assertions.assertTrue(log.mkdirs());
        StringBuilder commit = new StringBuilder();
        ObjectNode protocol = MAPPER.createObjectNode();
        protocol.putObject("protocol").put("minReaderVersion", 1).put("minWriterVersion", 2);
        commit.append(MAPPER.writeValueAsString(protocol)).append('\n');
        ObjectNode meta = MAPPER.createObjectNode();
        ObjectNode md = meta.putObject("metaData");
        md.put("id", UUID.randomUUID().toString());
        md.putObject("format").put("provider", "parquet").putObject("options");
        ObjectNode schema = MAPPER.createObjectNode();
        schema.put("type", "struct");
        ArrayNode fields = schema.putArray("fields");
        for (String field : List.of("id:long", "d:date", "dt:string")) {
            String[] nameAndType = field.split(":");
            fields.addObject().put("name", nameAndType[0]).put("type", nameAndType[1]).put("nullable", true)
                    .putObject("metadata");
        }
        md.put("schemaString", MAPPER.writeValueAsString(schema));
        md.putArray("partitionColumns").add("dt");
        md.putObject("configuration");
        md.put("createdTime", System.currentTimeMillis());
        commit.append(MAPPER.writeValueAsString(meta)).append('\n');
        commit.append(add("a", 100, 0L, 99L, 0, "2025-01-01", "2025-01-10"));
        commit.append(add("a", 100, 100L, 199L, 10, "2025-02-01", "2025-02-10"));
        commit.append(add("b", 50, 0L, 49L, 0, "2025-01-01", "2025-01-10"));
        commit.append(add("c", 30, null, null, 0, null, null));
        Files.writeString(new File(log, String.format("%020d.json", 0)).toPath(), commit.toString(),
                StandardCharsets.UTF_8);
        path = dir.getAbsolutePath();
    }

    private static String add(String dt, long rows, Long idMin, Long idMax, long idNulls, String dMin, String dMax)
            throws Exception {
        ObjectNode stats = MAPPER.createObjectNode();
        stats.put("numRecords", rows);
        ObjectNode min = stats.putObject("minValues");
        ObjectNode max = stats.putObject("maxValues");
        ObjectNode nulls = stats.putObject("nullCount");
        if (idMin != null) {
            min.put("id", idMin);
            max.put("id", idMax);
            nulls.put("id", idNulls);
            min.put("d", dMin);
            max.put("d", dMax);
            nulls.put("d", 0);
        }
        ObjectNode action = MAPPER.createObjectNode();
        ObjectNode add = action.putObject("add");
        add.put("path", "dt=" + dt + "/part-" + UUID.randomUUID() + ".parquet");
        add.putObject("partitionValues").put("dt", dt);
        add.put("size", 1000);
        add.put("modificationTime", System.currentTimeMillis());
        add.put("dataChange", true);
        add.put("stats", MAPPER.writeValueAsString(stats));
        return MAPPER.writeValueAsString(action) + "\n";
    }

    @BeforeEach
    public void saveBudget() {
        budget = Config.delta_lake_scan_stats_planning_budget_ms;
        Config.delta_lake_scan_stats_planning_budget_ms = -1;
    }

    @AfterEach
    public void tearDown() {
        ConnectContext.remove();
        Config.delta_lake_scan_stats_planning_budget_ms = budget;
    }

    private static OptimizerContext optimizerContext() {
        ConnectContext ctx = new ConnectContext();
        ctx.setThreadLocalInfo();
        OptimizerContext oc = OptimizerFactory.mockContext(ctx, new ColumnRefFactory());
        oc.getSessionVariable().setDisableTableStatsFromMetadataForSingleTable(false);
        return oc;
    }

    private static Map<ColumnRefOperator, Column> columns(DeltaLakePlanningBench.Env env, OptimizerContext oc) {
        Map<ColumnRefOperator, Column> columns = new HashMap<>();
        for (Column c : env.table.getFullSchema()) {
            columns.put(oc.getColumnRefFactory().create(c.getName(), c.getType(), c.isAllowNull()), c);
        }
        return columns;
    }

    private static ColumnRefOperator ref(Map<ColumnRefOperator, Column> columns, String name) {
        return columns.keySet().stream().filter(column -> column.getName().equals(name)).findFirst().orElseThrow();
    }

    private static ScalarOperator cmp(BinaryType op, ScalarOperator column, ConstantOperator value) {
        return new BinaryPredicateOperator(op, column, value);
    }

    private static ScalarOperator dtEq(ScalarOperator dt, String value) {
        return cmp(BinaryType.EQ, dt, ConstantOperator.createVarchar(value));
    }

    private static Statistics stats(DeltaLakePlanningBench.Env env, OptimizerContext oc,
                                    Map<ColumnRefOperator, Column> columns, ScalarOperator predicate) {
        return DeltaLakePlanningBench.plannedStatistics(DeltaLakePlanningBench.newMetadata(), env, oc, columns,
                predicate);
    }

    @Test
    public void testInterpolatesAcceptedDataComparisons() throws Exception {
        for (boolean columnStatistics : List.of(true, false)) {
            OptimizerContext oc = optimizerContext();
            oc.getSessionVariable().setEnableDeltaLakeColumnStatistics(columnStatistics);
            DeltaLakePlanningBench.Env env = DeltaLakePlanningBench.openTable(path);
            Map<ColumnRefOperator, Column> columns = columns(env, oc);
            ColumnRefOperator id = ref(columns, "id");
            ColumnRefOperator d = ref(columns, "d");
            ColumnRefOperator dt = ref(columns, "dt");

            // the first file of 'a' keeps half its rows; the kernel skips the second by its min
            ScalarOperator a = dtEq(dt, "a");
            ScalarOperator idLt50 = cmp(BinaryType.LT, id, ConstantOperator.createBigint(50));
            Statistics s = stats(env, oc, columns, Utils.compoundAnd(a, idLt50));
            Assertions.assertEquals(50, s.getOutputRowCount(), 1e-6);
            Assertions.assertEquals(List.of(a, idLt50), s.getAppliedConjuncts());
            Assertions.assertEquals(List.of(idLt50), s.getEstimatedConjuncts());

            // two conjuncts on one column are intersected first, and the column's NULLs taken out once:
            // 50 of 100 values, 90 of 100 rows not NULL
            ScalarOperator idGe100 = cmp(BinaryType.GE, id, ConstantOperator.createBigint(100));
            ScalarOperator idLt150 = cmp(BinaryType.LT, id, ConstantOperator.createBigint(150));
            s = stats(env, oc, columns, Utils.compoundAnd(a, idGe100, idLt150));
            Assertions.assertEquals(45, s.getOutputRowCount(), 1e-6);
            Assertions.assertEquals(List.of(a, idGe100, idLt150), s.getAppliedConjuncts());
            Assertions.assertEquals(List.of(idGe100, idLt150), s.getEstimatedConjuncts());

            // a DATE comparison: 5 of the 10 days of the first file of 'a'
            ScalarOperator dLe = cmp(BinaryType.LE, d, ConstantOperator.createDate(LocalDateTime.of(2025, 1, 5, 0, 0)));
            s = stats(env, oc, columns, Utils.compoundAnd(a, dLe));
            Assertions.assertEquals(50, s.getOutputRowCount(), 1e-6);
            Assertions.assertEquals(List.of(a, dLe), s.getAppliedConjuncts());

            // the comparison covers every file's range: only the NULLs are taken out (100 + 90 + 50)
            ScalarOperator ab = new InPredicateOperator(false, dt, ConstantOperator.createVarchar("a"),
                    ConstantOperator.createVarchar("b"));
            ScalarOperator idLt1000 = cmp(BinaryType.LT, id, ConstantOperator.createBigint(1000));
            s = stats(env, oc, columns, Utils.compoundAnd(ab, idLt1000));
            Assertions.assertEquals(240, s.getOutputRowCount(), 1e-6);
            Assertions.assertEquals(List.of(ab, idLt1000), s.getAppliedConjuncts());

            // a comparison the source does not interpolate is neither accepted nor used to skip files
            ScalarOperator idIn = new InPredicateOperator(false, id, ConstantOperator.createBigint(500),
                    ConstantOperator.createBigint(600));
            s = stats(env, oc, columns, Utils.compoundAnd(a, idIn));
            Assertions.assertEquals(200, s.getOutputRowCount(), 1e-6);
            Assertions.assertEquals(List.of(a), s.getAppliedConjuncts());
            Assertions.assertEquals(List.of(), s.getEstimatedConjuncts());
            ConnectContext.remove();
        }
    }

    // A file without the min/max of an accepted data column declines the count; the files are counted again with
    // the partition conjuncts only, which the statistics report.
    @Test
    public void testCountsByPartitionWhenAFileHasNoBounds() throws Exception {
        OptimizerContext oc = optimizerContext();
        DeltaLakePlanningBench.Env env = DeltaLakePlanningBench.openTable(path);
        Map<ColumnRefOperator, Column> columns = columns(env, oc);
        ColumnRefOperator id = ref(columns, "id");
        ColumnRefOperator dt = ref(columns, "dt");
        ScalarOperator c = dtEq(dt, "c");
        ScalarOperator idLt10 = cmp(BinaryType.LT, id, ConstantOperator.createBigint(10));

        Statistics s = stats(env, oc, columns, Utils.compoundAnd(c, idLt10));
        Assertions.assertEquals(30, s.getOutputRowCount(), 1e-6);
        Assertions.assertEquals(List.of(c), s.getAppliedConjuncts());
        Assertions.assertEquals(List.of(), s.getEstimatedConjuncts());

        // no partition conjunct: every file, nothing applied (100 + 100 + 50 + 30)
        s = stats(env, oc, columns, idLt10);
        Assertions.assertEquals(280, s.getOutputRowCount(), 1e-6);
        Assertions.assertEquals(List.of(), s.getAppliedConjuncts());
    }

    // Another scan of the snapshot with the same predicate reuses the collection, its report on its own conjuncts.
    @Test
    public void testReusedReportMapsOntoTheScan() throws Exception {
        OptimizerContext oc = optimizerContext();
        DeltaLakePlanningBench.Env env = DeltaLakePlanningBench.openTable(path);
        DeltaLakeMetadata metadata = DeltaLakePlanningBench.newMetadata();
        Map<ColumnRefOperator, Column> first = columns(env, oc);
        Map<ColumnRefOperator, Column> second = columns(env, oc);
        ScalarOperator firstIdLt = cmp(BinaryType.LT, ref(first, "id"), ConstantOperator.createBigint(50));
        ScalarOperator secondIdLt = cmp(BinaryType.LT, ref(second, "id"), ConstantOperator.createBigint(50));
        ScalarOperator firstA = dtEq(ref(first, "dt"), "a");
        ScalarOperator secondA = dtEq(ref(second, "dt"), "a");

        Statistics collected = DeltaLakePlanningBench.plannedStatistics(metadata, env, oc, first,
                Utils.compoundAnd(firstA, firstIdLt));
        Statistics reused = DeltaLakePlanningBench.plannedStatistics(metadata, env, oc, second,
                Utils.compoundAnd(secondA, secondIdLt));
        Assertions.assertEquals(collected.getOutputRowCount(), reused.getOutputRowCount(), 1e-6);
        Assertions.assertEquals(List.of(secondA, secondIdLt), reused.getAppliedConjuncts());
        Assertions.assertEquals(List.of(secondIdLt), reused.getEstimatedConjuncts());
    }

    private static DeltaLakeAddFileStatsSerDe fileStats(long rows, String column, Object min, Object max,
                                                        long nulls) {
        Map<String, Object> mins = new HashMap<>();
        Map<String, Object> maxs = new HashMap<>();
        Map<String, Object> nullCounts = new HashMap<>();
        if (min != null) {
            mins.put(column, min);
            maxs.put(column, max);
        }
        nullCounts.put(column, (double) nulls);
        return new DeltaLakeAddFileStatsSerDe(rows, mins, maxs, nullCounts);
    }

    @Test
    public void testRangeFraction() {
        StructType schema = new StructType()
                .add("ts", TimestampNTZType.TIMESTAMP_NTZ)
                .add("tz", TimestampType.TIMESTAMP)
                .add("x", DoubleType.DOUBLE)
                .add("m", new DecimalType(10, 2))
                .add("s", StringType.STRING)
                .add("p", LongType.LONG);
        Set<String> partitions = Set.of("p");
        ColumnRefOperator ts = new ColumnRefOperator(1, com.starrocks.type.DateType.DATETIME, "ts", true);
        ColumnRefOperator tz = new ColumnRefOperator(2, com.starrocks.type.DateType.DATETIME, "tz", true);
        ColumnRefOperator x = new ColumnRefOperator(3, com.starrocks.type.FloatType.DOUBLE, "x", true);
        ColumnRefOperator s = new ColumnRefOperator(5, com.starrocks.type.VarcharType.VARCHAR, "s", true);
        ColumnRefOperator p = new ColumnRefOperator(6, com.starrocks.type.IntegerType.BIGINT, "p", true);

        // TIMESTAMP_NTZ: the first 12 of 24 hours, the max truncated to milliseconds
        ScalarOperator tsLt = cmp(BinaryType.LT, ts,
                ConstantOperator.createDatetime(LocalDateTime.of(2025, 1, 1, 12, 0)));
        Assertions.assertEquals("ts", DeltaLakeRangeFraction.interpolableColumn(tsLt, schema, partitions));
        double share = DeltaLakeRangeFraction.of(List.of(tsLt), schema)
                .of(fileStats(10, "ts", "2025-01-01T00:00:00.000", "2025-01-01T23:59:59.999", 0));
        Assertions.assertEquals(0.5, share, 1e-6);

        // a constant on the left is compared the other way round; a continuous column takes a range
        ScalarOperator xGt = new BinaryPredicateOperator(BinaryType.LT, ConstantOperator.createDouble(2.5), x);
        Assertions.assertEquals("x", DeltaLakeRangeFraction.interpolableColumn(xGt, schema, partitions));
        Assertions.assertEquals(0.75, DeltaLakeRangeFraction.of(List.of(xGt), schema)
                .of(fileStats(10, "x", 0.0, 10.0, 0)), 1e-6);
        // all NULL: no row kept, whatever the bounds
        Assertions.assertEquals(0, DeltaLakeRangeFraction.of(List.of(xGt), schema)
                .of(fileStats(10, "x", null, null, 10)), 1e-6);
        // no bounds: no fraction
        Assertions.assertTrue(Double.isNaN(DeltaLakeRangeFraction.of(List.of(xGt), schema)
                .of(fileStats(10, "x", null, null, 2))));
        // bounds but no null count: the share of rows the comparison keeps is unknown, so no fraction
        DeltaLakeAddFileStatsSerDe noNullCount = fileStats(10, "x", 0.0, 10.0, 0);
        noNullCount.nullCount.remove("x");
        Assertions.assertTrue(Double.isNaN(DeltaLakeRangeFraction.of(List.of(xGt), schema).of(noNullCount)));

        // not interpolated: a point of a continuous column, a TIMESTAMP with a zone, a string, a partition column
        Assertions.assertNull(DeltaLakeRangeFraction.interpolableColumn(
                cmp(BinaryType.EQ, x, ConstantOperator.createDouble(1)), schema, partitions));
        Assertions.assertNull(DeltaLakeRangeFraction.interpolableColumn(
                cmp(BinaryType.LT, tz, ConstantOperator.createDatetime(LocalDateTime.of(2025, 1, 1, 0, 0))),
                schema, partitions));
        Assertions.assertNull(DeltaLakeRangeFraction.interpolableColumn(
                cmp(BinaryType.LT, s, ConstantOperator.createVarchar("a")), schema, partitions));
        Assertions.assertNull(DeltaLakeRangeFraction.interpolableColumn(
                cmp(BinaryType.LT, p, ConstantOperator.createBigint(1)), schema, partitions));
        Assertions.assertNull(DeltaLakeRangeFraction.interpolableColumn(
                cmp(BinaryType.LT, ts, ConstantOperator.createNull(com.starrocks.type.DateType.DATETIME)),
                schema, partitions));
        Assertions.assertEquals(new ArrayList<>(List.of("x")),
                new ArrayList<>(DeltaLakeRangeFraction.of(List.of(xGt), schema).columns()));
    }

    // A TIMESTAMP_NTZ beyond the microseconds a double holds exactly has no one-value step: a constant there is not
    // interpolated, and a file whose bound is there (its truncated max included) has no fraction, so the count declines.
    @Test
    public void testRangeFractionOfTimestampsBeyondExactMicros() {
        StructType schema = new StructType().add("ts", TimestampNTZType.TIMESTAMP_NTZ);
        ColumnRefOperator ts = new ColumnRefOperator(1, com.starrocks.type.DateType.DATETIME, "ts", true);
        for (int year : List.of(2300, 9999, 1600)) {
            Assertions.assertNull(DeltaLakeRangeFraction.interpolableColumn(cmp(BinaryType.EQ, ts,
                    ConstantOperator.createDatetime(LocalDateTime.of(year, 1, 1, 0, 0))), schema, Set.of()), "" + year);
        }
        ScalarOperator tsEq = cmp(BinaryType.EQ, ts, ConstantOperator.createDatetime(LocalDateTime.of(2025, 1, 1, 0, 0)));
        Assertions.assertEquals("ts", DeltaLakeRangeFraction.interpolableColumn(tsEq, schema, Set.of()));
        DeltaLakeRangeFraction fraction = DeltaLakeRangeFraction.of(List.of(tsEq), schema);
        // a usual file: one microsecond of a second's width
        Assertions.assertEquals(1e-6, fraction.of(fileStats(10, "ts", "2025-01-01T00:00:00.000",
                "2025-01-01T00:00:00.999", 0)), 1e-9);
        // a file reaching past the exact microseconds
        Assertions.assertTrue(Double.isNaN(fraction.of(fileStats(10, "ts", "2025-01-01T00:00:00.000",
                "2300-01-01T00:00:00.000", 0))));
        // a max exact itself, but not once the 999us its truncation dropped are added back
        String lastExactMillis = LocalDateTime.ofEpochSecond(9_007_199_254L, 740_000_000, ZoneOffset.UTC).toString();
        Assertions.assertTrue(Double.isNaN(fraction.of(fileStats(10, "ts", "2025-01-01T00:00:00.000",
                lastExactMillis, 0))));
    }
}
