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
import com.google.common.collect.Sets;
import com.google.gson.JsonArray;
import com.google.gson.JsonParser;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.connector.PartitionInfo;
import com.starrocks.connector.iceberg.Partition;
import com.starrocks.connector.partitiontraits.DefaultTraits;
import com.starrocks.connector.statistics.ConnectorAnalyzeTask;
import com.starrocks.connector.statistics.ConnectorTableColumnKey;
import com.starrocks.connector.statistics.ConnectorTableColumnStats;
import com.starrocks.connector.statistics.ConnectorTableTriggerAnalyzeMgr;
import com.starrocks.connector.statistics.StatisticsUtils;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.plan.ConnectorPlanTestBase;
import com.starrocks.utframe.UtFrameUtils;
import io.trino.hive.$internal.org.apache.commons.lang3.tuple.Triple;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

// Query-triggered collections of a table with many partitions, run one after another through ConnectorAnalyzeTask
// against an in-memory statistics table. A batch is 10 partitions here.
public class ExternalSampleBatchTest {
    private static ConnectContext ctx;

    // column -> stored partition name -> epoch seconds of the row
    private static final Map<String, Map<String, Long>> ROWS = new HashMap<>();
    private static List<String> partitions;
    private static Map<String, Long> modifiedMs;
    // partitions whose collection writes no row
    private static final Set<String> BROKEN = new HashSet<>();
    // columns no collection writes a row for
    private static final Set<String> BROKEN_COLUMNS = new HashSet<>();
    private static final List<List<String>> READ = new ArrayList<>();
    private static final List<List<String>> READ_COLUMNS = new ArrayList<>();
    private static boolean queriesFail;

    private static int savedBatch;
    private static int savedCap;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        ctx = UtFrameUtils.createDefaultCtx();
        ConnectorPlanTestBase.mockHiveCatalog(ctx);
        savedBatch = Config.statistic_sample_collect_partition_size;
        savedCap = Config.connector_table_query_trigger_max_sample_partitions;
    }

    @BeforeEach
    public void setUp() {
        Config.statistic_sample_collect_partition_size = 10;
        ROWS.clear();
        BROKEN.clear();
        BROKEN_COLUMNS.clear();
        READ.clear();
        READ_COLUMNS.clear();
        queriesFail = false;
        modifiedMs = null;
        partitions = names(0, 25);
        new MockUp<DefaultTraits>() {
            @Mock
            public List<String> getPartitionNames() {
                return new ArrayList<>(partitions);
            }

            @Mock
            public Map<String, PartitionInfo> getPartitionNameWithPartitionInfo() {
                if (modifiedMs == null) {
                    throw new UnsupportedOperationException("no change times");
                }
                Map<String, PartitionInfo> result = new HashMap<>();
                modifiedMs.forEach((p, ms) -> result.put(p, new Partition(ms * 1000)));
                return result;
            }
        };
        new MockUp<ExternalFullStatisticsCollectJob>() {
            @Mock
            public List<JsonArray> executeRepoDQL(ConnectContext context, String sql) {
                if (queriesFail) {
                    throw new IllegalStateException("statistics table unavailable");
                }
                return answer(sql);
            }
        };
        new MockUp<ExternalSampleStatisticsCollectJob>() {
            @Mock
            public void collect(mockit.Invocation inv, ConnectContext context, AnalyzeStatus status) {
                ExternalSampleStatisticsCollectJob job = inv.getInvokedInstance();
                READ.add(List.copyOf(job.getPartitionNames()));
                READ_COLUMNS.add(List.copyOf(job.getColumnNames()));
                long now = System.currentTimeMillis() / 1000;
                for (String column : job.getColumnNames()) {
                    for (String partition : job.getPartitionNames()) {
                        if (!BROKEN.contains(partition) && !BROKEN_COLUMNS.contains(column)) {
                            ROWS.computeIfAbsent(column, k -> new TreeMap<>()).put(partition, now);
                        }
                    }
                }
            }
        };
        analyzeMgr().getAnalyzeStatusMap().clear();
        analyzeMgr().getExternalBasicStatsMetaMap().clear();
        // forget what earlier tests met
        ExternalSampleBatchPlanner.clearStates();
    }

    @AfterEach
    public void tearDown() {
        Config.statistic_sample_collect_partition_size = savedBatch;
        Config.connector_table_query_trigger_max_sample_partitions = savedCap;
        Config.enable_connector_query_trigger_extend_sample = true;
        analyzeMgr().getAnalyzeStatusMap().clear();
        analyzeMgr().getExternalBasicStatsMetaMap().clear();
    }

    private static List<String> names(int from, int to) {
        return IntStream.range(from, to).mapToObj(i -> String.format("o_orderdate=%04d", i))
                .collect(Collectors.toCollection(ArrayList::new));
    }

    private static AnalyzeMgr analyzeMgr() {
        return GlobalStateMgr.getCurrentState().getAnalyzeMgr();
    }

    private static Table table() {
        return GlobalStateMgr.getCurrentState().getMetadataMgr().getTable(ctx, "hive0", "partitioned_db", "orders");
    }

    private static Optional<AnalyzeStatus> run(String... columns) {
        Triple<String, Database, Table> triple = StatisticsUtils.getTableTripleByUUID(ctx, table().getUUID());
        return new ConnectorAnalyzeTask(triple, Sets.newHashSet(columns)).run();
    }

    private static ColumnStatsMeta meta(String column) {
        ExternalBasicStatsMeta meta = analyzeMgr().getExternalTableBasicStatsMeta("hive0", "partitioned_db", "orders");
        return meta == null ? null : meta.getColumnStatsMeta(column);
    }

    // Makes the statistics of the column look `hours` old: the recorded time and the rows.
    private static void age(String column, long hours) {
        ExternalBasicStatsMeta meta =
                analyzeMgr().getExternalTableBasicStatsMeta("hive0", "partitioned_db", "orders").clone();
        ColumnStatsMeta old = meta.getColumnStatsMeta(column);
        ColumnStatsMeta aged = new ColumnStatsMeta(column, old.getType(), old.getUpdateTime().minusHours(hours),
                Collections.emptySet(), old.getAllPartitionSize(), 0);
        aged.setRemainingPartitionCount(old.getRemainingPartitionCount());
        meta.addColumnStatsMeta(aged);
        analyzeMgr().replayAddExternalBasicStatsMeta(meta);
        ROWS.get(column).replaceAll((p, t) -> t - hours * 3600);
    }

    private static Set<String> inList(String sql, String prefix) {
        Matcher m = Pattern.compile(Pattern.quote(prefix) + " \\(([^)]*)\\)").matcher(sql);
        if (!m.find()) {
            return null;
        }
        Set<String> values = new HashSet<>();
        Matcher v = Pattern.compile("'([^']*)'").matcher(m.group(1));
        while (v.find()) {
            values.add(v.group(1));
        }
        return values;
    }

    private static List<JsonArray> answer(String sql) {
        Set<String> columns = inList(sql, "column_name IN");
        Set<String> in = inList(sql, "partition_name IN");
        List<JsonArray> result = new ArrayList<>();
        Map<String, Map<String, Long>> rows = new TreeMap<>();
        ROWS.forEach((c, byPartition) -> {
            if (columns.contains(c)) {
                Map<String, Long> kept = new TreeMap<>(byPartition);
                if (in != null) {
                    kept.keySet().retainAll(in);
                }
                if (!kept.isEmpty()) {
                    rows.put(c, kept);
                }
            }
        });
        if (sql.startsWith("SELECT column_name, count(distinct partition_name)")) {
            boolean sum = sql.contains("sum(row_count)");
            rows.forEach((c, r) -> result.add(json("'" + c + "'," + r.size() + (sum ? "," + r.size() * 100 : ""))));
        } else if (sql.startsWith("SELECT DISTINCT column_name")) {
            rows.forEach((c, r) -> result.add(json("'" + c + "'")));
        } else if (sql.startsWith("SELECT column_name, partition_name")) {
            long since = Long.parseLong(sql.substring(sql.lastIndexOf(">=") + 2).trim());
            rows.forEach((c, r) -> r.forEach((p, t) -> {
                if (t >= since) {
                    result.add(json("'" + c + "','" + p + "'"));
                }
            }));
        } else if (sql.startsWith("SELECT partition_name, min(t)")) {
            Matcher m = Pattern.compile("if\\(column_name = '([^']*)'").matcher(sql);
            Assertions.assertTrue(m.find());
            Set<String> names = new HashSet<>();
            rows.values().forEach(r -> names.addAll(r.keySet()));
            for (String p : names) {
                long oldest = rows.values().stream().filter(r -> r.containsKey(p)).mapToLong(r -> r.get(p)).min()
                        .getAsLong();
                long count = rows.values().stream().filter(r -> r.containsKey(p)).count();
                boolean anchor = rows.getOrDefault(m.group(1), Map.of()).containsKey(p);
                result.add(json("'" + p + "'," + oldest + "," + count + "," + (anchor ? 1 : 0)));
            }
        } else {
            Assertions.fail("unexpected query: " + sql);
        }
        return result;
    }

    private static JsonArray json(String values) {
        return JsonParser.parseString("[" + values + "]").getAsJsonArray();
    }

    @Test
    public void testStaticTableIsCompletedBatchByBatch() {
        Assertions.assertTrue(run("o_orderkey").isPresent());
        ColumnStatsMeta first = meta("o_orderkey");
        Assertions.assertEquals(15, first.getRemainingPartitionCount());
        Assertions.assertEquals(25, first.getAllPartitionSize());
        Assertions.assertFalse(first.isFullCoverageByRows());

        run("o_orderkey");
        Assertions.assertEquals(5, meta("o_orderkey").getRemainingPartitionCount());
        // more partitions are not a refresh: the clock that paces those stands still
        Assertions.assertEquals(first.getUpdateTime(), meta("o_orderkey").getUpdateTime());

        AnalyzeStatus last = run("o_orderkey").orElseThrow();
        Assertions.assertEquals("EXTEND", last.getProperties().get("sample_batch_type"));
        Assertions.assertEquals("20", last.getProperties().get("sample_collected_partitions"));
        ColumnStatsMeta complete = meta("o_orderkey");
        Assertions.assertEquals(0, complete.getRemainingPartitionCount());
        Assertions.assertTrue(complete.isFullCoverageByRows());
        Assertions.assertFalse(complete.isSampleExtendable(0));

        // every partition was read exactly once, and nothing is left to do
        Assertions.assertEquals(List.of(10, 10, 5), READ.stream().map(List::size).collect(Collectors.toList()));
        Assertions.assertEquals(new HashSet<>(partitions),
                READ.stream().flatMap(List::stream).collect(Collectors.toSet()));
        Assertions.assertTrue(run("o_orderkey").isEmpty());
        Assertions.assertEquals(3, READ.size());
    }

    @Test
    public void testCoverageStopsAtTheLimitAndGoesOnWhenItIsRaised() {
        Config.connector_table_query_trigger_max_sample_partitions = 15;
        run("o_orderkey");
        run("o_orderkey");
        Assertions.assertEquals(List.of(10, 5), READ.stream().map(List::size).collect(Collectors.toList()));
        Assertions.assertEquals(10, meta("o_orderkey").getRemainingPartitionCount());
        Assertions.assertTrue(run("o_orderkey").isEmpty());

        Config.connector_table_query_trigger_max_sample_partitions = 0;
        run("o_orderkey");
        Assertions.assertEquals(0, meta("o_orderkey").getRemainingPartitionCount());
    }

    @Test
    public void testRefreshesDoNotPushTheCoveragePastTheLimit() {
        Config.connector_table_query_trigger_max_sample_partitions = 15;
        run("o_orderkey");
        run("o_orderkey");
        modifiedMs = new HashMap<>();
        partitions.forEach(p -> modifiedMs.put(p, 1000L));
        for (int i = 0; i < 3; i++) {
            age("o_orderkey", 24);
            LocalDateTime aged = meta("o_orderkey").getUpdateTime();
            run("o_orderkey");
            Assertions.assertTrue(meta("o_orderkey").getUpdateTime().isAfter(aged));
            Assertions.assertEquals(10, meta("o_orderkey").getRemainingPartitionCount());
        }

        // a dropped partition gives its place to one without rows
        String dropped = READ.get(0).get(0);
        partitions = partitions.stream().filter(p -> !p.equals(dropped)).collect(Collectors.toList());
        age("o_orderkey", 24);
        run("o_orderkey");
        Assertions.assertEquals(9, meta("o_orderkey").getRemainingPartitionCount());
    }

    @Test
    public void testRefreshGoesFirstAndMovesTheClock() {
        run("o_orderkey");
        age("o_orderkey", 24);
        LocalDateTime aged = meta("o_orderkey").getUpdateTime();
        // two partitions with rows changed an hour ago, the others long before their rows
        List<String> changed = READ.get(0).subList(0, 2);
        modifiedMs = new HashMap<>();
        partitions.forEach(p -> modifiedMs.put(p, 1000L));
        changed.forEach(p -> modifiedMs.put(p, System.currentTimeMillis() - 3600_000L));

        AnalyzeStatus status = run("o_orderkey").orElseThrow();
        Assertions.assertEquals("REFRESH", status.getProperties().get("sample_batch_type"));
        Assertions.assertTrue(READ.get(1).containsAll(changed));
        // free places took partitions without rows instead of reading unchanged ones again
        Assertions.assertEquals(10, READ.get(1).size());
        Set<String> again = new HashSet<>(READ.get(1));
        again.retainAll(READ.get(0));
        Assertions.assertEquals(new HashSet<>(changed), again);
        Assertions.assertTrue(meta("o_orderkey").getUpdateTime().isAfter(aged));
        Assertions.assertEquals(7, meta("o_orderkey").getRemainingPartitionCount());

        // no longer due: back to adding partitions
        status = run("o_orderkey").orElseThrow();
        Assertions.assertEquals("EXTEND", status.getProperties().get("sample_batch_type"));
    }

    // 20 of 35 partitions have rows of a day ago, and the first `changed` of them changed a minute ago.
    private static LocalDateTime changeAfterTwoBatches(int changed) {
        partitions = names(0, 35);
        run("o_orderkey");
        run("o_orderkey");
        age("o_orderkey", 24);
        modifiedMs = new HashMap<>();
        partitions.forEach(p -> modifiedMs.put(p, 1000L));
        new TreeMap<>(ROWS.get("o_orderkey")).keySet().stream().limit(changed)
                .forEach(p -> modifiedMs.put(p, System.currentTimeMillis() - 60_000L));
        return meta("o_orderkey").getUpdateTime();
    }

    @Test
    public void testChangesOfMoreThanOneBatchAreAllRefreshedBeforeExtending() {
        LocalDateTime aged = changeAfterTwoBatches(15);
        Set<String> changed = modifiedMs.entrySet().stream().filter(e -> e.getValue() > 1000L)
                .map(Map.Entry::getKey).collect(Collectors.toSet());

        Assertions.assertEquals("REFRESH", run("o_orderkey").orElseThrow().getProperties().get("sample_batch_type"));
        Assertions.assertTrue(changed.containsAll(READ.get(2)));
        Assertions.assertEquals(aged, meta("o_orderkey").getUpdateTime());

        // the other five, none of the first ten again although they changed only just before being read
        Assertions.assertEquals("REFRESH", run("o_orderkey").orElseThrow().getProperties().get("sample_batch_type"));
        Assertions.assertTrue(Collections.disjoint(READ.get(2), READ.get(3)));
        Set<String> read = new HashSet<>(READ.get(2));
        read.addAll(READ.get(3));
        Assertions.assertTrue(read.containsAll(changed));
        Assertions.assertTrue(meta("o_orderkey").getUpdateTime().isAfter(aged));

        Assertions.assertEquals("EXTEND", run("o_orderkey").orElseThrow().getProperties().get("sample_batch_type"));
        Assertions.assertEquals(0, meta("o_orderkey").getRemainingPartitionCount());
    }

    @Test
    public void testBrokenPartitionsDoNotKeepARefreshRoundOpen() {
        LocalDateTime aged = changeAfterTwoBatches(20);
        BROKEN.addAll(new TreeMap<>(ROWS.get("o_orderkey")).keySet().stream().limit(3).collect(Collectors.toList()));
        run("o_orderkey");
        Assertions.assertEquals(aged, meta("o_orderkey").getUpdateTime());
        run("o_orderkey");
        // only the three broken ones are left
        Assertions.assertTrue(meta("o_orderkey").getUpdateTime().isAfter(aged));
        Assertions.assertEquals("EXTEND", run("o_orderkey").orElseThrow().getProperties().get("sample_batch_type"));
    }

    @Test
    public void testAPartitionChangedAfterItsRowIsRefreshedEvenIfTheRowIsRecent() {
        LocalDateTime aged = changeAfterTwoBatches(0);
        String partition = READ.get(0).get(0);
        // the row was written when the column was already due, and the partition changed after that
        long now = System.currentTimeMillis();
        ROWS.get("o_orderkey").put(partition, now / 1000 - 120);
        modifiedMs.put(partition, now - 60_000L);
        run("o_orderkey");
        Assertions.assertTrue(READ.get(2).contains(partition));
        Assertions.assertTrue(meta("o_orderkey").getUpdateTime().isAfter(aged));
    }

    @Test
    public void testColumnsOverDifferentPartitionsAreRefreshedApartAtTheLimit() {
        Config.connector_table_query_trigger_max_sample_partitions = 15;
        partitions = names(0, 60);
        for (String column : List.of("o_orderkey", "o_custkey")) {
            run(column);
            run(column);
        }
        long old = System.currentTimeMillis() / 1000;
        ROWS.put("o_orderkey", new TreeMap<>());
        ROWS.put("o_custkey", new TreeMap<>());
        names(0, 15).forEach(p -> ROWS.get("o_orderkey").put(p, old));
        names(30, 45).forEach(p -> ROWS.get("o_custkey").put(p, old));
        age("o_orderkey", 24);
        age("o_custkey", 24);
        modifiedMs = new HashMap<>();
        partitions.forEach(p -> modifiedMs.put(p, System.currentTimeMillis() - 60_000L));
        READ.clear();
        for (int i = 0; i < 4; i++) {
            Assertions.assertEquals("REFRESH", run("o_orderkey", "o_custkey").orElseThrow().getProperties()
                    .get("sample_batch_type"));
        }
        Assertions.assertEquals(15, ROWS.get("o_orderkey").size());
        Assertions.assertEquals(15, ROWS.get("o_custkey").size());
        Assertions.assertEquals(45, meta("o_orderkey").getRemainingPartitionCount());
        Assertions.assertTrue(run("o_orderkey", "o_custkey").isEmpty());
    }

    @Test
    public void testWithoutChangeTimesOneBatchIsRefreshedPerInterval() {
        LocalDateTime aged = changeAfterTwoBatches(0);
        modifiedMs = null;
        Assertions.assertEquals("REFRESH", run("o_orderkey").orElseThrow().getProperties().get("sample_batch_type"));
        Assertions.assertTrue(meta("o_orderkey").getUpdateTime().isAfter(aged));
        Assertions.assertEquals("EXTEND", run("o_orderkey").orElseThrow().getProperties().get("sample_batch_type"));
    }

    @Test
    public void testNothingChangedAtTheIntervalOnlyMovesTheClock() {
        partitions = names(0, 12);
        run("o_orderkey");
        run("o_orderkey");
        age("o_orderkey", 24);
        modifiedMs = new HashMap<>();
        partitions.forEach(p -> modifiedMs.put(p, 1000L));
        LocalDateTime aged = meta("o_orderkey").getUpdateTime();
        Assertions.assertTrue(run("o_orderkey").isEmpty());
        Assertions.assertEquals(2, READ.size());
        Assertions.assertTrue(meta("o_orderkey").getUpdateTime().isAfter(aged));
    }

    @Test
    public void testDroppedPartitionsDoNotCount() {
        partitions = names(0, 12);
        run("o_orderkey");
        run("o_orderkey");
        Assertions.assertEquals(0, meta("o_orderkey").getRemainingPartitionCount());
        age("o_orderkey", 24);
        // one dropped, one added: as many rows as partitions, yet one partition has none
        partitions = names(1, 13);
        modifiedMs = new HashMap<>();
        partitions.forEach(p -> modifiedMs.put(p, 1000L));
        run("o_orderkey");
        Assertions.assertEquals(List.of("o_orderdate=0012"), READ.get(2));
        Assertions.assertEquals(12, meta("o_orderkey").getAllPartitionSize());
        Assertions.assertEquals(0, meta("o_orderkey").getRemainingPartitionCount());

        // the same with the collection failing: the row of the dropped partition does not stand in
        partitions = names(2, 14);
        partitions.forEach(p -> modifiedMs.put(p, 1000L));
        BROKEN.add("o_orderdate=0013");
        age("o_orderkey", 24);
        Assertions.assertThrows(IllegalStateException.class, () -> run("o_orderkey"));
        Assertions.assertEquals(1, meta("o_orderkey").getRemainingPartitionCount());
    }

    @Test
    public void testBrokenPartitionsDoNotHoldBackTheOthers() {
        BROKEN.addAll(names(0, 5));
        // partitions that failed once are left for the end
        for (int i = 0; i < 3; i++) {
            run("o_orderkey");
        }
        Assertions.assertEquals(5, meta("o_orderkey").getRemainingPartitionCount());
        // only broken ones are left: a failure, so that the queue backs off instead of trying at every query
        Assertions.assertThrows(IllegalStateException.class, () -> run("o_orderkey"));
        Assertions.assertEquals(5, meta("o_orderkey").getRemainingPartitionCount());
        BROKEN.clear();
        run("o_orderkey");
        Assertions.assertEquals(0, meta("o_orderkey").getRemainingPartitionCount());
    }

    @Test
    public void testAFailingRefreshLetsExtendGoOn() {
        run("o_orderkey");
        age("o_orderkey", 24);
        LocalDateTime aged = meta("o_orderkey").getUpdateTime();
        BROKEN.addAll(READ.get(0));
        // no change times: every partition with rows is read again, and none of them can be
        Assertions.assertThrows(IllegalStateException.class, () -> run("o_orderkey"));
        Assertions.assertEquals(aged, meta("o_orderkey").getUpdateTime());
        Assertions.assertEquals("EXTEND", run("o_orderkey").orElseThrow().getProperties().get("sample_batch_type"));
        Assertions.assertEquals(5, meta("o_orderkey").getRemainingPartitionCount());
        // still due, and the broken partitions now make way for those that can be read
        Assertions.assertEquals("REFRESH", run("o_orderkey").orElseThrow().getProperties().get("sample_batch_type"));
        Assertions.assertTrue(Collections.disjoint(READ.get(0), READ.get(3)));
        Assertions.assertTrue(meta("o_orderkey").getUpdateTime().isAfter(aged));
        Assertions.assertEquals("EXTEND", run("o_orderkey").orElseThrow().getProperties().get("sample_batch_type"));
        Assertions.assertEquals(0, meta("o_orderkey").getRemainingPartitionCount());
    }

    @Test
    public void testColumnsAtDifferentCoverage() {
        run("o_orderkey");
        // a new column starts with its own batch, joined by the other one only where that has no row
        run("o_orderkey", "o_custkey");
        Assertions.assertTrue(READ_COLUMNS.get(1).contains("o_custkey"));
        if (READ_COLUMNS.get(1).contains("o_orderkey")) {
            Assertions.assertTrue(Collections.disjoint(READ.get(0), READ.get(1)));
        }
        for (int i = 0; i < 6; i++) {
            run("o_orderkey", "o_custkey");
        }
        Assertions.assertEquals(0, meta("o_orderkey").getRemainingPartitionCount());
        Assertions.assertEquals(0, meta("o_custkey").getRemainingPartitionCount());
        // each column read each partition once
        for (String column : List.of("o_orderkey", "o_custkey")) {
            int reads = IntStream.range(0, READ.size()).filter(i -> READ_COLUMNS.get(i).contains(column))
                    .map(i -> READ.get(i).size()).sum();
            Assertions.assertEquals(25, reads, column);
        }
    }

    @Test
    public void testAColumnThatGetsNoRowsDoesNotStopTheOthers() {
        BROKEN_COLUMNS.add("o_custkey");
        run("o_orderkey", "o_custkey");
        Assertions.assertEquals(15, meta("o_orderkey").getRemainingPartitionCount());
        Assertions.assertNull(meta("o_custkey"));
    }

    @Test
    public void testPartitionColumnGoesAlongAndIsRecordedAsFull() {
        Assertions.assertTrue(StatisticUtils.isDirectValuePartitionColumn(table(), "o_orderdate"));
        new MockUp<ExternalFullStatisticsCollectJob>() {
            @Mock
            public List<JsonArray> executeRepoDQL(ConnectContext context, String sql) {
                return answer(sql);
            }

            @Mock
            public Map<String, Set<Long>> getCollectedPartitionsByColumn() {
                Set<Long> all = partitions.stream().map(ExternalSampleBatchTest::hash).collect(Collectors.toSet());
                return Maps.newHashMap(Map.of("o_orderdate", all));
            }
        };
        run("o_orderkey", "o_custkey", "o_orderdate");
        Set<String> all = Set.of("o_orderkey", "o_custkey", "o_orderdate");
        Assertions.assertEquals(all, new HashSet<>(READ_COLUMNS.get(0)));
        // the table's column list (SHOW STATS META) names every collected column, not only the partition one
        ExternalBasicStatsMeta tableMeta =
                analyzeMgr().getExternalTableBasicStatsMeta("hive0", "partitioned_db", "orders");
        Assertions.assertEquals(all, new HashSet<>(tableMeta.getColumns()));
        Assertions.assertEquals(all, tableMeta.getColumnStatsMetaMap().keySet());
        Assertions.assertNull(meta("o_orderdate").getRemainingPartitionCount());
        Assertions.assertTrue(meta("o_orderdate").isFullCoverageByRows());
        Assertions.assertEquals(15, meta("o_orderkey").getRemainingPartitionCount());
        Assertions.assertEquals(15, meta("o_custkey").getRemainingPartitionCount());
    }

    private static long hash(String partition) {
        return partition.hashCode();
    }

    @Test
    public void testDefaultPartitionIsReachedLast() {
        partitions = names(0, 11);
        partitions.add("o_orderdate=__HIVE_DEFAULT_PARTITION__");
        run("o_orderkey");
        Assertions.assertFalse(READ.get(0).contains("o_orderdate=__HIVE_DEFAULT_PARTITION__"));
        run("o_orderkey");
        Assertions.assertEquals(0, meta("o_orderkey").getRemainingPartitionCount());
    }

    @Test
    public void testMetaWithoutRemainingCountIsUpgraded() {
        // written before the remaining count existed: the partitions it recorded tell that it can be extended
        ExternalBasicStatsMeta old = new ExternalBasicStatsMeta("hive0", "partitioned_db", "orders",
                Lists.newArrayList("o_orderkey"), StatsConstants.AnalyzeType.SAMPLE, LocalDateTime.now(),
                Maps.newHashMap());
        old.addColumnStatsMeta(new ColumnStatsMeta("o_orderkey", StatsConstants.AnalyzeType.SAMPLE,
                LocalDateTime.now(), Sets.newHashSet(1L, 2L, 3L), 25, 0));
        ExternalBasicStatsMeta read = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(old), ExternalBasicStatsMeta.class);
        Assertions.assertNull(read.getColumnStatsMeta("o_orderkey").getRemainingPartitionCount());
        Assertions.assertTrue(read.getColumnStatsMeta("o_orderkey").isSampleExtendable(3000));
        analyzeMgr().replayAddExternalBasicStatsMeta(read);
        long now = System.currentTimeMillis() / 1000;
        names(0, 3).forEach(p -> ROWS.computeIfAbsent("o_orderkey", k -> new TreeMap<>()).put(p, now));

        run("o_orderkey");
        Assertions.assertTrue(Collections.disjoint(READ.get(0), names(0, 3)));
        ColumnStatsMeta meta = meta("o_orderkey");
        Assertions.assertEquals(12, meta.getRemainingPartitionCount());
        ColumnStatsMeta copy = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(meta), ColumnStatsMeta.class);
        Assertions.assertEquals(12, copy.getRemainingPartitionCount());
        Assertions.assertTrue(meta.simpleString(true).contains("remaining_partition_size=12"), meta.simpleString(true));
    }

    @Test
    public void testUnreadableStatisticsTableLeavesTheMetaAlone() {
        run("o_orderkey");
        ColumnStatsMeta before = meta("o_orderkey");
        queriesFail = true;
        Assertions.assertThrows(IllegalStateException.class, () -> run("o_orderkey"));
        Assertions.assertSame(before, meta("o_orderkey"));
    }

    @Test
    public void testSwitchOffSamplesOnce() {
        Config.enable_connector_query_trigger_extend_sample = false;
        run("o_orderkey");
        Assertions.assertEquals(1, READ.size());
        Assertions.assertNull(meta("o_orderkey").getRemainingPartitionCount());
        ConnectorTableTriggerAnalyzeMgr mgr = new ConnectorTableTriggerAnalyzeMgr();
        mgr.checkAndUpdateTableStats(freshStats());
        Assertions.assertEquals(0, mgr.getConnectorAnalyzeTaskQueue().getPendingTaskSize());
    }

    @Test
    public void testTriggerQueuesAColumnThatCanBeExtended() {
        run("o_orderkey");
        ConnectorTableTriggerAnalyzeMgr mgr = new ConnectorTableTriggerAnalyzeMgr();
        mgr.checkAndUpdateTableStats(freshStats());
        Assertions.assertEquals(1, mgr.getConnectorAnalyzeTaskQueue().getPendingTaskSize());

        run("o_orderkey");
        run("o_orderkey");
        mgr = new ConnectorTableTriggerAnalyzeMgr();
        mgr.checkAndUpdateTableStats(freshStats());
        Assertions.assertEquals(0, mgr.getConnectorAnalyzeTaskQueue().getPendingTaskSize());
    }

    private static Map<ConnectorTableColumnKey, Optional<ConnectorTableColumnStats>> freshStats() {
        return Map.of(new ConnectorTableColumnKey(table().getUUID(), "o_orderkey"),
                Optional.of(new ConnectorTableColumnStats(ColumnStatistic.unknown(), 100, null)));
    }

    @Test
    public void testEstimatesAreKeptUntilEveryPartitionHasRows() {
        ExternalSampleBatch batch = batch(ExternalSampleBatch.Type.EXTEND, names(10, 20), List.of(), null);
        Database db = StatisticsUtils.getTableTripleByUUID(ctx, table().getUUID()).getMiddle();
        ExternalBasicStatsMeta current = batch.buildMeta(null, db, Map.of("o_orderkey", 10), Set.of("o_orderkey"),
                Map.of("o_orderkey", new ExternalSampleEstimate(50, 1000, 7)));
        Assertions.assertEquals(1000, current.getColumnStatsMeta("o_orderkey").getSampleRowCountEstimate());
        // none made this time: the last one stands
        ExternalBasicStatsMeta next = batch.buildMeta(current, db, Map.of("o_orderkey", 20), Set.of("o_orderkey"),
                Map.of());
        Assertions.assertEquals(1000, next.getColumnStatsMeta("o_orderkey").getSampleRowCountEstimate());
        Assertions.assertEquals(50, next.getColumnStatsMeta("o_orderkey").getSampleNdvEstimate());
        // complete: the rows say it all
        next = batch.buildMeta(next, db, Map.of("o_orderkey", 25), Set.of("o_orderkey"), Map.of());
        Assertions.assertEquals(0, next.getColumnStatsMeta("o_orderkey").getSampleRowCountEstimate());
        // a first sample too small a part of what was asked for is not recorded
        Assertions.assertNull(batch.buildMeta(null, db, Map.of("o_orderkey", 1), Set.of("o_orderkey"), Map.of()));
    }

    private static ExternalSampleBatch batch(ExternalSampleBatch.Type type, List<String> selected,
                                             List<String> outliers,
                                             ExternalSampleStatisticsCollectJob.PartitionSizes sizes) {
        return new ExternalSampleBatch(type, "hive0", table(), List.of("o_orderkey"), selected, partitions,
                Map.of("o_orderkey", LocalDateTime.now()), new HashSet<>(names(0, 10)), List.of("gone"), outliers,
                sizes);
    }

    @Test
    public void testStrataCoverEveryCollectedPartition() throws Exception {
        // 1 outlier of 1000 rows, 24 partitions of 10
        Map<String, Long> sizes = new HashMap<>();
        partitions.forEach(p -> sizes.put(p, 10L));
        sizes.put(partitions.get(0), 1000L);
        ExternalSampleBatch batch = batch(ExternalSampleBatch.Type.EXTEND, names(10, 20), names(0, 1),
                new ExternalSampleStatisticsCollectJob.PartitionSizes(sizes, false));
        Database db = StatisticsUtils.getTableTripleByUUID(ctx, table().getUUID()).getMiddle();
        ExternalSampleStatisticsCollectJob job = new ExternalSampleStatisticsCollectJob("hive0", db, table(),
                batch.getPartitions(), List.of("o_orderkey"),
                List.of(StatisticUtils.getQueryStatisticsColumnType(table(), "o_orderkey")),
                StatsConstants.AnalyzeType.SAMPLE, StatsConstants.ScheduleType.ONCE, Maps.newHashMap(), partitions);
        job.setBatch(batch);
        String sql = job.buildStrataSQL(List.of("o_orderkey"));
        Assertions.assertTrue(sql.contains("partition_name NOT IN ('gone')"), sql);
        Assertions.assertTrue(sql.contains("sum(if(o, 1, 0))"), sql);

        // the outlier was read by an earlier batch: its rows still count once, not scaled up
        JsonArray[] row = new JsonArray[1];
        new MockUp<ExternalFullStatisticsCollectJob>() {
            @Mock
            public List<JsonArray> executeRepoDQL(ConnectContext context, String query) {
                return List.of(row[0]);
            }

            @Mock
            public boolean mayTruncateUnscaled(String partition) {
                return false;
            }
        };
        AnalyzeStatus status = new ExternalAnalyzeStatus(1, "hive0", "partitioned_db", "orders", table().getUUID(),
                List.of("o_orderkey"), StatsConstants.AnalyzeType.SAMPLE, StatsConstants.ScheduleType.ONCE,
                Maps.newHashMap(), LocalDateTime.now());
        // 19 regular partitions with 190 rows, the outlier's 1000
        long checksum = ExternalSampleStatisticsCollectJob.partitionChecksum(table(), batch.coveredPartitions());
        row[0] = json("'o_orderkey',190,0,19,100,100,100,19,100,19,1000,0,150,1," + checksum);
        job.estimateStrata(ctx, status, List.of("o_orderkey"), job.columnTypes, 1);
        Assertions.assertEquals(1240, job.getSampleEstimates().get("o_orderkey").rowCount(), 0.1);

        // a covered partition without its row: the sizes would not match the rows, so no new estimate
        ExternalSampleStatisticsCollectJob other = new ExternalSampleStatisticsCollectJob("hive0", db, table(),
                batch.getPartitions(), List.of("o_orderkey"), job.columnTypes, StatsConstants.AnalyzeType.SAMPLE,
                StatsConstants.ScheduleType.ONCE, Maps.newHashMap(), partitions);
        other.setBatch(batch);
        // nor for a column with rows of as many, but other partitions
        for (String values : List.of("'o_orderkey',180,0,18,100,100,100,18,100,18,1000,0,150,1," + checksum,
                "'o_orderkey',190,0,19,100,100,100,19,100,19,1000,0,150,1," + (checksum + 1))) {
            row[0] = json(values);
            other.estimateStrata(ctx, status, List.of("o_orderkey"), job.columnTypes, 1);
            ExternalSampleEstimate none = other.getSampleEstimates().get("o_orderkey");
            Assertions.assertTrue(none == null || none.rowCount() == 0);
        }
    }

    @Test
    public void testSelection() {
        // outliers first, failed ones last
        List<String> picked = ExternalSampleBatchPlanner.selectUncollected(names(0, 20), names(5, 7),
                Set.copyOf(names(0, 3)), 10, List.of(), false);
        Assertions.assertEquals(names(5, 7), picked.subList(0, 2));
        Assertions.assertEquals(10, picked.size());
        Assertions.assertTrue(Collections.disjoint(picked, names(0, 3)));
        picked = ExternalSampleBatchPlanner.selectUncollected(names(0, 5), List.of(), Set.copyOf(names(0, 3)), 10,
                List.of(), false);
        Assertions.assertEquals(5, picked.size());
        Assertions.assertEquals(names(0, 3), picked.subList(2, 5));

        // a partition changed while an earlier job was still reading counts as changed
        Map<String, ExternalSampleBatchPlanner.PartitionRows> rows = new HashMap<>();
        names(0, 3).forEach(p -> rows.put(p, new ExternalSampleBatchPlanner.PartitionRows(10_000, 1, true)));
        Map<String, Long> modified = Map.of("o_orderdate=0000", 9_000_000L, "o_orderdate=0001", 5_000_000L);
        Assertions.assertEquals(List.of("o_orderdate=0000", "o_orderdate=0002"),
                ExternalSampleBatchPlanner.selectRefresh(names(0, 3), rows, modified, Set.of(), 3600,
                        Long.MAX_VALUE, 10, 10).partitions());

        Assertions.assertEquals(ExternalSampleBatch.Type.EXTEND, ExternalSampleBatchPlanner.chooseType(
                List.of(ExternalSampleBatch.Type.REFRESH, ExternalSampleBatch.Type.EXTEND),
                ExternalSampleBatch.Type.REFRESH));
        Assertions.assertEquals(ExternalSampleBatch.Type.REFRESH, ExternalSampleBatchPlanner.chooseType(
                List.of(ExternalSampleBatch.Type.REFRESH), ExternalSampleBatch.Type.REFRESH));
        Assertions.assertNull(ExternalSampleBatchPlanner.chooseType(List.of(), null));
    }
}
