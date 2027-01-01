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

package com.starrocks.catalog;

import com.google.common.collect.Sets;
import com.starrocks.catalog.mv.MVTimelinessArbiter;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.mv.pct.BaseToMVPartitionMapping;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.scheduler.Constants;
import com.starrocks.scheduler.ExecuteOption;
import com.starrocks.scheduler.TaskRun;
import com.starrocks.scheduler.mv.pct.MVPCTRefreshProcessor;
import com.starrocks.scheduler.persist.MVTaskRunExtraMessage;
import com.starrocks.sql.common.DmlException;
import com.starrocks.sql.common.PCellSetMapping;
import com.starrocks.sql.common.PCellSortedSet;
import com.starrocks.sql.common.PartitionDiffResult;
import com.starrocks.sql.common.RangePartitionDiffer;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MVTestBase;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Set;

/**
 * End-to-end tests for the MV table property {@code enable_mv_mirror_base_partition}:
 * <ul>
 *   <li>DDL validation on CREATE / ALTER MATERIALIZED VIEW (one-way enable, PCT-only, date_trunc >= day),</li>
 *   <li>multi-base-table alignment and 1:1 refresh convergence,</li>
 *   <li>migrating an existing eager MV via ALTER MV without re-refreshing untouched daily partitions,</li>
 *   <li>query rewrite timeliness consistency ({@code differ == null} path),</li>
 *   <li>bounded refresh (disjoint preserved, partial overlap rejected upfront before any DDL),</li>
 *   <li>EXPLAIN REFRESH and {@code auto_refresh_partitions_limit} safety.</li>
 * </ul>
 */
public class MVMirrorBasePartitionTest extends MVTestBase {

    private static final String MAY_RANGE = "PARTITION p202105 values [('2021-05-01'),('2021-06-01'))";
    private static final String JUNE_RANGE = "PARTITION p202106 values [('2021-06-01'),('2021-07-01'))";
    private static final String JUNE_DAY1 = "PARTITION p20210601 values [('2021-06-01'),('2021-06-02'))";
    private static final String JUNE_DAY2 = "PARTITION p20210602 values [('2021-06-02'),('2021-06-03'))";

    @BeforeAll
    public static void beforeClass() throws Exception {
        MVTestBase.beforeClass();
        // three base tables that share the exact same (merged) month boundary
        for (String t : new String[] {"mirror_a1", "mirror_a2", "mirror_a3"}) {
            starRocksAssert.withTable(createTableSql(t, MAY_RANGE));
        }
        // base tables with non-overlapping boundaries: May + June
        starRocksAssert.withTable(createTableSql("mirror_b1", MAY_RANGE));
        starRocksAssert.withTable(createTableSql("mirror_b2", JUNE_RANGE));
        starRocksAssert.withTable(createTableSql("mirror_b3", MAY_RANGE));
    }

    private static String createTableSql(String name, String... partitions) {
        return "CREATE TABLE test." + name + "\n" +
                "(k1 date, k2 int, v1 int)\n" +
                "PARTITION BY RANGE(k1)\n" +
                "(" + String.join(", ", partitions) + ")\n" +
                "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                "PROPERTIES('replication_num'='1');";
    }

    private static String createMvSql(String mvName, String t1, String t2, String t3, boolean enableMirror) {
        String mirrorProp = enableMirror ? ", 'enable_mv_mirror_base_partition'='true'" : "";
        return "create materialized view test." + mvName + "\n" +
                "partition by date_trunc('day', k1)\n" +
                "distributed by hash(k2) buckets 3\n" +
                "properties('replication_num'='1', 'partition_refresh_number'='-1'" + mirrorProp + ")\n" +
                "refresh deferred manual\n" +
                "as select a.k1, a.k2, a.v1 + b.v1 + c.v1 as v1\n" +
                "from test." + t1 + " a\n" +
                "join test." + t2 + " b on a.k1 = b.k1\n" +
                "join test." + t3 + " c on a.k1 = c.k1;";
    }

    private static String createDayPartitionMvSql(String mvName, String tableName, boolean enableMirror) {
        String mirrorProp = enableMirror ? ", 'enable_mv_mirror_base_partition'='true'" : "";
        return "create materialized view test." + mvName + "\n" +
                "partition by date_trunc('day', k1)\n" +
                "distributed by hash(k2) buckets 3\n" +
                "properties('replication_num'='1', 'partition_refresh_number'='-1'" + mirrorProp + ")\n" +
                "refresh deferred manual\n" +
                "as select k1, k2, sum(v1) as v1 from test." + tableName + " group by k1, k2";
    }

    @Test
    public void testPropertyValidationAndOneWayAlter() throws Exception {
        // 1. Valid CREATE with enable_mv_mirror_base_partition = true
        starRocksAssert.withMaterializedView(
                createDayPartitionMvSql("mv_prop_valid", "mirror_a1", true),
                (mvName) -> {
                    MaterializedView mv = getMv(DB_NAME, (String) mvName);
                    Assertions.assertTrue(mv.getTableProperty().enableMvMirrorBasePartition());
                    Assertions.assertTrue(mv.getMaterializedViewDdlStmt(true)
                            .contains("\"enable_mv_mirror_base_partition\" = \"true\""));
                    Assertions.assertEquals("true",
                            mv.getMaterializedViewPropMap()
                                    .get(PropertyAnalyzer.PROPERTIES_ENABLE_MV_MIRROR_BASE_PARTITION));

                    // TableProperty Gson round-trip preserves the flag
                    String json = GsonUtils.GSON.toJson(mv.getTableProperty());
                    TableProperty deserialized = GsonUtils.GSON.fromJson(json, TableProperty.class);
                    Assertions.assertTrue(deserialized.enableMvMirrorBasePartition());
                    Assertions.assertTrue(new TableProperty(mv.getTableProperty()).enableMvMirrorBasePartition());

                    // One-way: disabling once enabled is rejected
                    Exception ex = Assertions.assertThrows(Exception.class, () ->
                            starRocksAssert.alterMvProperties(
                                    "ALTER MATERIALIZED VIEW test.mv_prop_valid " +
                                            "SET ('enable_mv_mirror_base_partition' = 'false')"));
                    Assertions.assertTrue(ex.getMessage().contains("Disabling 'enable_mv_mirror_base_partition'"),
                            ex.getMessage());
                    Assertions.assertTrue(mv.getTableProperty().enableMvMirrorBasePartition());

                    // Re-setting true (even uppercase) is an idempotent no-op
                    starRocksAssert.alterMvProperties(
                            "ALTER MATERIALIZED VIEW test.mv_prop_valid " +
                                    "SET ('enable_mv_mirror_base_partition' = 'TRUE')");
                    Assertions.assertEquals("true", mv.getTableProperty().getProperties()
                            .get(PropertyAnalyzer.PROPERTIES_ENABLE_MV_MIRROR_BASE_PARTITION));
                });

        // 2. Alias partition syntax: SELECT date_trunc('day', k1) AS d ... PARTITION BY (d)
        starRocksAssert.withMaterializedView(
                "create materialized view test.mv_prop_alias\n" +
                        "partition by (d)\n" +
                        "distributed by hash(k2) buckets 3\n" +
                        "properties('replication_num'='1', 'enable_mv_mirror_base_partition'='true')\n" +
                        "refresh deferred manual\n" +
                        "as select date_trunc('day', k1) as d, k2, sum(v1) as v1 from test.mirror_a1 group by d, k2",
                (mvName) -> {
                    MaterializedView mv = getMv(DB_NAME, (String) mvName);
                    Assertions.assertTrue(mv.getTableProperty().enableMvMirrorBasePartition());
                });

        // 3. Invalid boolean value rejected
        Assertions.assertThrows(Exception.class, () -> starRocksAssert.withMaterializedView(
                "create materialized view test.mv_prop_bad_bool\n" +
                        "partition by date_trunc('day', k1)\n" +
                        "distributed by hash(k2) buckets 3\n" +
                        "properties('replication_num'='1', 'enable_mv_mirror_base_partition'='yes')\n" +
                        "refresh deferred manual\n" +
                        "as select k1, k2, sum(v1) as v1 from test.mirror_a1 group by k1, k2"));

        // 4. Non-partitioned MV rejected
        Assertions.assertThrows(Exception.class, () -> starRocksAssert.withMaterializedView(
                "create materialized view test.mv_prop_unpart\n" +
                        "distributed by hash(k2) buckets 3\n" +
                        "properties('replication_num'='1', 'enable_mv_mirror_base_partition'='true')\n" +
                        "refresh deferred manual\n" +
                        "as select k1, k2, sum(v1) as v1 from test.mirror_a1 group by k1, k2"));

        // 5. SlotRef (direct column partition, not date_trunc) rejected
        Assertions.assertThrows(Exception.class, () -> starRocksAssert.withMaterializedView(
                "create materialized view test.mv_prop_slotref\n" +
                        "partition by k1\n" +
                        "distributed by hash(k2) buckets 3\n" +
                        "properties('replication_num'='1', 'enable_mv_mirror_base_partition'='true')\n" +
                        "refresh deferred manual\n" +
                        "as select k1, k2, sum(v1) as v1 from test.mirror_a1 group by k1, k2"));

        // 6. Sub-day date_trunc('hour', ...) rejected
        starRocksAssert.withTable("CREATE TABLE test.mirror_dt_tbl\n" +
                "(ts datetime, k2 int, v1 int)\n" +
                "PARTITION BY RANGE(ts) (PARTITION p1 VALUES [('2021-05-01 00:00:00'),('2021-05-02 00:00:00')))\n" +
                "DISTRIBUTED BY HASH(k2) BUCKETS 3 PROPERTIES('replication_num'='1');");
        Assertions.assertThrows(Exception.class, () -> starRocksAssert.withMaterializedView(
                "create materialized view test.mv_prop_hour\n" +
                        "partition by date_trunc('hour', ts)\n" +
                        "distributed by hash(k2) buckets 3\n" +
                        "properties('replication_num'='1', 'enable_mv_mirror_base_partition'='true')\n" +
                        "refresh deferred manual\n" +
                        "as select ts, k2, sum(v1) as v1 from test.mirror_dt_tbl group by ts, k2"));

        // 7. List-partitioned MV rejected
        starRocksAssert.withTable("CREATE TABLE test.mirror_list_tbl\n" +
                "(city varchar(20), k2 int, v1 int)\n" +
                "PARTITION BY LIST(city) (PARTITION p1 VALUES IN ('bj'))\n" +
                "DISTRIBUTED BY HASH(k2) BUCKETS 3 PROPERTIES('replication_num'='1');");
        Assertions.assertThrows(Exception.class, () -> starRocksAssert.withMaterializedView(
                "create materialized view test.mv_prop_list\n" +
                        "partition by (city)\n" +
                        "distributed by hash(k2) buckets 3\n" +
                        "properties('replication_num'='1', 'enable_mv_mirror_base_partition'='true')\n" +
                        "refresh deferred manual\n" +
                        "as select city, k2, sum(v1) as v1 from test.mirror_list_tbl group by city, k2"));

        // 8. ALTER MV on non-date_trunc MV rejected
        starRocksAssert.withMaterializedView(
                "create materialized view test.mv_prop_alter_reject\n" +
                        "partition by k1\n" +
                        "distributed by hash(k2) buckets 3\n" +
                        "properties('replication_num'='1')\n" +
                        "refresh deferred manual\n" +
                        "as select k1, k2, sum(v1) as v1 from test.mirror_a1 group by k1, k2",
                (mvName) -> {
                    Assertions.assertThrows(Exception.class, () ->
                            starRocksAssert.alterMvProperties(
                                    "ALTER MATERIALIZED VIEW test.mv_prop_alter_reject " +
                                            "SET ('enable_mv_mirror_base_partition' = 'true')"));
                    // Setting false on an already-false MV is a no-op
                    starRocksAssert.alterMvProperties(
                            "ALTER MATERIALIZED VIEW test.mv_prop_alter_reject " +
                                    "SET ('enable_mv_mirror_base_partition' = 'false')");
                });

        // 9. Non-PCT refresh_mode (INCREMENTAL and AUTO) rejected on ALTER
        starRocksAssert.withMaterializedView(
                createDayPartitionMvSql("mv_prop_non_pct", "mirror_a1", false),
                (mvName) -> {
                    MaterializedView mv = getMv(DB_NAME, (String) mvName);
                    mv.setCurrentRefreshMode(MaterializedView.RefreshMode.INCREMENTAL);
                    try {
                        Exception incEx = Assertions.assertThrows(Exception.class, () ->
                                starRocksAssert.alterMvProperties(
                                        "ALTER MATERIALIZED VIEW test.mv_prop_non_pct " +
                                                "SET ('enable_mv_mirror_base_partition' = 'true')"));
                        Assertions.assertTrue(incEx.getMessage().contains("refresh_mode is PCT"), incEx.getMessage());

                        mv.setCurrentRefreshMode(MaterializedView.RefreshMode.AUTO);
                        Exception autoEx = Assertions.assertThrows(Exception.class, () ->
                                starRocksAssert.alterMvProperties(
                                        "ALTER MATERIALIZED VIEW test.mv_prop_non_pct " +
                                                "SET ('enable_mv_mirror_base_partition' = 'true')"));
                        Assertions.assertTrue(autoEx.getMessage().contains("refresh_mode is PCT"), autoEx.getMessage());
                    } finally {
                        mv.setCurrentRefreshMode(MaterializedView.RefreshMode.PCT);
                    }
                });
    }

    @Test
    public void testMirrorThreeBaseTablesConvergeToOneMonthPartition() {
        starRocksAssert.withMaterializedView(
                createMvSql("mv_mirror_aligned", "mirror_a1", "mirror_a2", "mirror_a3", true),
                (mvName) -> {
                    MaterializedView mv = getMv(DB_NAME, (String) mvName);

                    // 1) merge + diff: 3 base tables with the same month boundary -> one month mv partition
                    RangePartitionDiffer differ = new RangePartitionDiffer(
                            mv, MVTimelinessArbiter.QueryRewriteParams.ofRefresh(), null);
                    PartitionDiffResult result = differ.computePartitionDiff(null);
                    Assertions.assertEquals(Sets.newHashSet("p20210501_20210601"),
                            result.diff.getAdds().getPartitionNames());
                    Assertions.assertTrue(result.diff.getDeletes().isEmpty());
                    Assertions.assertEquals(3, result.refBaseTablePartitionMap.size());
                    for (BaseToMVPartitionMapping mapping : result.refBaseTablePartitionMap.values()) {
                        Assertions.assertEquals(Sets.newHashSet("p202105"),
                                mapping.cells().getPartitionNames());
                    }

                    // 2) generateBaseRefMap: each base table's month partition maps to exactly one mv partition
                    Map<Table, PCellSetMapping> baseRefMap = differ.generateBaseRefMap(
                            BaseToMVPartitionMapping.extractCells(result.refBaseTablePartitionMap),
                            result.diff.getAdds());
                    Assertions.assertEquals(3, baseRefMap.size());
                    for (Table baseTable : baseRefMap.keySet()) {
                        Assertions.assertEquals(Sets.newHashSet("p20210501_20210601"),
                                baseRefMap.get(baseTable).get("p202105").getPartitionNames());
                    }

                    // 3) generateMvRefMap: the mv month partition maps back to one base partition per table
                    Map<String, Map<Table, PCellSortedSet>> mvRefMap = differ.generateMvRefMap(
                            result.diff.getAdds(),
                            BaseToMVPartitionMapping.extractCells(result.refBaseTablePartitionMap));
                    Assertions.assertEquals(Sets.newHashSet("p20210501_20210601"), mvRefMap.keySet());
                    Map<Table, PCellSortedSet> mvToBase = mvRefMap.get("p20210501_20210601");
                    Assertions.assertEquals(3, mvToBase.size());
                    for (PCellSortedSet cells : mvToBase.values()) {
                        Assertions.assertEquals(Sets.newHashSet("p202105"), cells.getPartitionNames());
                    }

                    // 4) refresh task extra_message converges as well
                    TaskRun initTaskRun = buildMVTaskRun(mv, DB_NAME);
                    initTaskRun.initStatus(UUIDUtil.genUUID().toString(), System.currentTimeMillis());
                    initTaskRun.executeTaskRun();

                    // Query rewrite timeliness path (differ == null) must also use mirror mapper and see no diff
                    RangePartitionDiffer rewriteDiffer = new RangePartitionDiffer(
                            mv, MVTimelinessArbiter.QueryRewriteParams.ofQueryRewrite(null), null);
                    PartitionDiffResult rewriteDiff = rewriteDiffer.computePartitionDiff(null);
                    Assertions.assertTrue(rewriteDiff.diff.getAdds().isEmpty(),
                            "query rewrite adds: " + rewriteDiff.diff.getAdds());
                    Assertions.assertTrue(rewriteDiff.diff.getDeletes().isEmpty(),
                            "query rewrite deletes: " + rewriteDiff.diff.getDeletes());

                    // change one day inside the merged month partition: still only one mv partition to refresh
                    executeInsertSql(connectContext,
                            "insert into mirror_a1 partition(p202105) values('2021-05-06', 1, 1);");

                    TaskRun taskRun = buildMVTaskRun(mv, DB_NAME);
                    taskRun.initStatus(UUIDUtil.genUUID().toString(), System.currentTimeMillis());
                    taskRun.executeTaskRun();
                    MVPCTRefreshProcessor processor = getPartitionBasedRefreshProcessor(taskRun);
                    MVTaskRunExtraMessage extraMessage = processor.getMVTaskRunExtraMessage();
                    Assertions.assertEquals(Sets.newHashSet("p20210501_20210601"),
                            extraMessage.getMvPartitionsToRefresh());
                    Assertions.assertEquals(
                            Sets.newHashSet("mirror_a1", "mirror_a2", "mirror_a3"),
                            extraMessage.getRefBasePartitionsToRefreshMap().keySet());
                    Assertions.assertEquals(
                            Sets.newHashSet("mirror_a1", "mirror_a2", "mirror_a3"),
                            extraMessage.getBasePartitionsToRefreshMap().keySet());
                    for (String expected : Sets.newHashSet("mirror_a1", "mirror_a2", "mirror_a3")) {
                        Assertions.assertEquals(Sets.newHashSet("p202105"),
                                extraMessage.getRefBasePartitionsToRefreshMap().get(expected));
                        Assertions.assertEquals(Sets.newHashSet("p202105"),
                                extraMessage.getBasePartitionsToRefreshMap().get(expected));
                    }
                });
    }

    @Test
    public void testEagerSplitsAlignedMergedMonthIntoSingleDays() {
        starRocksAssert.withMaterializedView(
                createMvSql("mv_eager_aligned", "mirror_a1", "mirror_a2", "mirror_a3", false),
                (mvName) -> {
                    MaterializedView mv = getMv(DB_NAME, (String) mvName);
                    RangePartitionDiffer differ = new RangePartitionDiffer(
                            mv, MVTimelinessArbiter.QueryRewriteParams.ofRefresh(), null);
                    PartitionDiffResult result = differ.computePartitionDiff(null);

                    // Even when all base tables' month partitions are aligned, eager still unrolls each
                    // merged month into one mv partition per day when mirror is off.
                    Set<String> adds = result.diff.getAdds().getPartitionNames();
                    Assertions.assertEquals(31, adds.size(), "eager mv partitions: " + adds);
                    Assertions.assertTrue(adds.contains("p20210501_20210502"), "eager mv partitions: " + adds);
                    Assertions.assertTrue(adds.contains("p20210531_20210601"), "eager mv partitions: " + adds);
                    Assertions.assertFalse(adds.contains("p20210501_20210601"), "eager mv partitions: " + adds);
                });
    }

    @Test
    public void testMirrorNonOverlappingBaseTablesAreNotMerged() {
        starRocksAssert.withMaterializedView(
                createMvSql("mv_mirror_nonoverlap", "mirror_b1", "mirror_b2", "mirror_b3", true),
                (mvName) -> {
                    MaterializedView mv = getMv(DB_NAME, (String) mvName);
                    RangePartitionDiffer differ = new RangePartitionDiffer(
                            mv, MVTimelinessArbiter.QueryRewriteParams.ofRefresh(), null);
                    PartitionDiffResult result = differ.computePartitionDiff(null);

                    // boundaries of the ref base tables must NOT be merged into one wide partition
                    Assertions.assertEquals(
                            Sets.newHashSet("p20210501_20210601", "p20210601_20210701"),
                            result.diff.getAdds().getPartitionNames());

                    TaskRun initTaskRun = buildMVTaskRun(mv, DB_NAME);
                    initTaskRun.initStatus(UUIDUtil.genUUID().toString(), System.currentTimeMillis());
                    initTaskRun.executeTaskRun();

                    executeInsertSql(connectContext,
                            "insert into mirror_b1 partition(p202105) values('2021-05-06', 1, 1);");
                    executeInsertSql(connectContext,
                            "insert into mirror_b2 partition(p202106) values('2021-06-06', 1, 1);");

                    TaskRun taskRun = buildMVTaskRun(mv, DB_NAME);
                    taskRun.initStatus(UUIDUtil.genUUID().toString(), System.currentTimeMillis());
                    taskRun.executeTaskRun();
                    MVPCTRefreshProcessor processor = getPartitionBasedRefreshProcessor(taskRun);
                    MVTaskRunExtraMessage extraMessage = processor.getMVTaskRunExtraMessage();

                    Assertions.assertEquals(
                            Sets.newHashSet("p20210501_20210601", "p20210601_20210701"),
                            extraMessage.getMvPartitionsToRefresh());
                    Map<String, Set<String>> refBaseMap = extraMessage.getRefBasePartitionsToRefreshMap();
                    Assertions.assertEquals(
                            Sets.newHashSet("mirror_b1", "mirror_b2", "mirror_b3"), refBaseMap.keySet());
                    Assertions.assertEquals(Sets.newHashSet("p202105"), refBaseMap.get("mirror_b1"));
                    Assertions.assertEquals(Sets.newHashSet("p202106"), refBaseMap.get("mirror_b2"));
                    Assertions.assertEquals(Sets.newHashSet("p202105"), refBaseMap.get("mirror_b3"));
                });
    }

    /**
     * Core production migration scenario: an existing daily MV over a base table with merged May + daily June
     * enables {@code enable_mv_mirror_base_partition} via ALTER MV. The next refresh migrates ONLY May to a
     * single month partition and does NOT re-refresh the untouched June daily partitions.
     */
    @Test
    public void testAlterEnableMirrorMigratesOnlyMergedMonthAndSkipsUntouchedDays() throws Exception {
        starRocksAssert.withTable(createTableSql("mirror_migrate1", MAY_RANGE, JUNE_DAY1, JUNE_DAY2));
        executeInsertSql(connectContext,
                "insert into mirror_migrate1 partition(p202105) values('2021-05-06', 1, 1);");
        executeInsertSql(connectContext,
                "insert into mirror_migrate1 partition(p20210601) values('2021-06-01', 1, 2);");
        executeInsertSql(connectContext,
                "insert into mirror_migrate1 partition(p20210602) values('2021-06-02', 1, 3);");

        starRocksAssert.withMaterializedView(
                createDayPartitionMvSql("mv_mirror_migrate", "mirror_migrate1", false),
                (mvName) -> {
                    MaterializedView mv = getMv(DB_NAME, (String) mvName);
                    refreshMV(DB_NAME, mv);
                    Assertions.assertEquals(33, mv.getRangePartitionMap().getPartitionNames().size());

                    starRocksAssert.alterMvProperties(
                            "ALTER MATERIALIZED VIEW test.mv_mirror_migrate " +
                                    "SET ('enable_mv_mirror_base_partition' = 'true')");

                    // Non-force refresh with no base data change: must replace May's 31 days with 1 month
                    // and materialize ONLY that month, leaving June's 2 day partitions unrefreshed.
                    TaskRun taskRun = buildMVTaskRun(mv, DB_NAME);
                    taskRun.initStatus(UUIDUtil.genUUID().toString(), System.currentTimeMillis());
                    Assertions.assertEquals(Constants.TaskRunState.SUCCESS, taskRun.executeTaskRun());

                    Assertions.assertEquals(
                            Sets.newHashSet("p20210501_20210601", "p20210601_20210602", "p20210602_20210603"),
                            mv.getRangePartitionMap().getPartitionNames());
                    MVPCTRefreshProcessor processor = getPartitionBasedRefreshProcessor(taskRun);
                    MVTaskRunExtraMessage extraMessage = processor.getMVTaskRunExtraMessage();
                    Assertions.assertEquals(Sets.newHashSet("p20210501_20210601"),
                            extraMessage.getMvPartitionsToRefresh(),
                            "untouched June daily partitions must not be re-refreshed: "
                                    + extraMessage.getMvPartitionsToRefresh());
                    Assertions.assertTrue(mv.isActive(), "mv inactive: " + mv.getInactiveReason());
                });
    }

    /**
     * Bounded refresh disjoint from a pending merged month preserves the out-of-range May daily history.
     */
    @Test
    public void testBoundedRefreshKeepsOutOfRangeMirrorHistory() throws Exception {
        starRocksAssert.withTable(createTableSql("mirror_c1", MAY_RANGE, JUNE_DAY1, JUNE_DAY2));
        starRocksAssert.withMaterializedView(
                createDayPartitionMvSql("mv_mirror_bounded", "mirror_c1", false),
                (mvName) -> {
                    MaterializedView mv = getMv(DB_NAME, (String) mvName);

                    refreshMV(DB_NAME, mv);
                    Set<String> before = mv.getRangePartitionMap().getPartitionNames();
                    Assertions.assertTrue(before.contains("p20210501_20210502"), "before: " + before);
                    Assertions.assertFalse(before.contains("p20210501_20210601"), "before: " + before);

                    starRocksAssert.alterMvProperties(
                            "ALTER MATERIALIZED VIEW test.mv_mirror_bounded " +
                                    "SET ('enable_mv_mirror_base_partition' = 'true')");

                    TaskRun taskRun = buildBoundedRun(mv, "2021-06-01", "2021-06-03", true);
                    Constants.TaskRunState state = taskRun.executeTaskRun();
                    Assertions.assertEquals(Constants.TaskRunState.SUCCESS, state,
                            "bounded refresh did not succeed");

                    MVPCTRefreshProcessor processor = getPartitionBasedRefreshProcessor(taskRun);
                    MVTaskRunExtraMessage extraMessage = processor.getMVTaskRunExtraMessage();
                    Set<String> refreshed = extraMessage.getMvPartitionsToRefresh();
                    Assertions.assertTrue(refreshed.contains("p20210601_20210602"), "refreshed: " + refreshed);
                    Assertions.assertTrue(refreshed.contains("p20210602_20210603"), "refreshed: " + refreshed);
                    Assertions.assertFalse(refreshed.contains("p20210501_20210502"), "refreshed: " + refreshed);

                    Set<String> after = mv.getRangePartitionMap().getPartitionNames();
                    Assertions.assertTrue(after.contains("p20210501_20210502"), "after: " + after);
                    Assertions.assertFalse(after.contains("p20210501_20210601"), "after: " + after);
                    Assertions.assertTrue(after.contains("p20210601_20210602"), "after: " + after);
                    Assertions.assertTrue(mv.isActive(), "mv inactive: " + mv.getInactiveReason());
                });
    }

    /**
     * With auto_refresh_partitions_limit=1, a complete refresh only migrates the in-window month and keeps
     * the out-of-window month's daily partitions intact.
     */
    @Test
    public void testAutoRefreshLimitKeepsMirrorHistory() throws Exception {
        starRocksAssert.withTable(createTableSql("mirror_limit1", MAY_RANGE, JUNE_RANGE));
        executeInsertSql(connectContext,
                "insert into mirror_limit1 partition(p202105) values('2021-05-06', 1, 1);");
        executeInsertSql(connectContext,
                "insert into mirror_limit1 partition(p202106) values('2021-06-06', 1, 2);");
        starRocksAssert.withMaterializedView(
                createDayPartitionMvSql("mv_mirror_limit", "mirror_limit1", false),
                (mvName) -> {
                    MaterializedView mv = getMv(DB_NAME, (String) mvName);
                    refreshMV(DB_NAME, mv);
                    Set<String> before = mv.getRangePartitionMap().getPartitionNames();
                    Assertions.assertTrue(before.contains("p20210501_20210502"), "before: " + before);
                    Assertions.assertFalse(before.contains("p20210501_20210601"), "before: " + before);

                    starRocksAssert.alterMvProperties(
                            "ALTER MATERIALIZED VIEW test.mv_mirror_limit " +
                                    "SET ('enable_mv_mirror_base_partition' = 'true')");
                    mv.getTableProperty().setAutoRefreshPartitionsLimit(1);
                    executeInsertSql(connectContext,
                            "insert into mirror_limit1 partition(p202106) values('2021-06-15', 2, 3);");

                    TaskRun taskRun = buildMVTaskRun(mv, DB_NAME);
                    taskRun.initStatus(UUIDUtil.genUUID().toString(), System.currentTimeMillis());
                    Constants.TaskRunState state = taskRun.executeTaskRun();
                    Assertions.assertEquals(Constants.TaskRunState.SUCCESS, state,
                            "complete refresh did not succeed");

                    Set<String> after = mv.getRangePartitionMap().getPartitionNames();
                    Assertions.assertTrue(after.contains("p20210501_20210502"), "after: " + after);
                    Assertions.assertTrue(after.contains("p20210531_20210601"), "after: " + after);
                    Assertions.assertFalse(after.contains("p20210501_20210601"), "after: " + after);
                    Assertions.assertTrue(after.contains("p20210601_20210701"), "after: " + after);

                    MVPCTRefreshProcessor processor = getPartitionBasedRefreshProcessor(taskRun);
                    MVTaskRunExtraMessage extraMessage = processor.getMVTaskRunExtraMessage();
                    Assertions.assertTrue(
                            extraMessage.getMvPartitionsToRefresh().contains("p20210601_20210701"),
                            "refreshed: " + extraMessage.getMvPartitionsToRefresh());
                    Assertions.assertFalse(
                            extraMessage.getMvPartitionsToRefresh().contains("p20210501_20210502"),
                            "refreshed: " + extraMessage.getMvPartitionsToRefresh());
                    Assertions.assertTrue(mv.isActive(), "mv inactive: " + mv.getInactiveReason());
                });
    }

    /**
     * EXPLAIN REFRESH must not apply a shape change to the live MV, and a subsequent real refresh still applies it.
     */
    @Test
    public void testExplainRefreshDoesNotApplyShapeChange() throws Exception {
        starRocksAssert.withTable(createTableSql("mirror_explain1", MAY_RANGE));
        executeInsertSql(connectContext,
                "insert into mirror_explain1 partition(p202105) values('2021-05-06', 1, 1);");
        starRocksAssert.withMaterializedView(
                createDayPartitionMvSql("mv_mirror_explain", "mirror_explain1", false),
                (mvName) -> {
                    MaterializedView mv = getMv(DB_NAME, (String) mvName);
                    refreshMV(DB_NAME, mv);
                    Set<String> dailyBefore = Set.copyOf(mv.getRangePartitionMap().getPartitionNames());
                    Assertions.assertEquals(31, dailyBefore.size());

                    starRocksAssert.alterMvProperties(
                            "ALTER MATERIALIZED VIEW test.mv_mirror_explain " +
                                    "SET ('enable_mv_mirror_base_partition' = 'true')");

                    TaskRun explainRun = buildMVTaskRun(mv, DB_NAME);
                    ExecuteOption executeOption = new ExecuteOption(explainRun.getTask());
                    Map<String, String> explainProps = executeOption.getTaskRunProperties();
                    explainProps.put(TaskRun.FORCE, "true");
                    explainProps.put(TaskRun.PARTITION_START, "2021-05-01");
                    explainProps.put(TaskRun.PARTITION_END, "2021-06-01");
                    String plan = explainMVRefreshExecPlan(mv, executeOption,
                            "explain refresh materialized view test.mv_mirror_explain " +
                                    "partition start (\"2021-05-01\") end (\"2021-06-01\") force;");
                    Assertions.assertNotNull(plan);
                    Assertions.assertEquals(dailyBefore, mv.getRangePartitionMap().getPartitionNames(),
                            "EXPLAIN reshaped the partitions");

                    // Partial-range EXPLAIN also retains existing layout without throwing or mutating partitions.
                    TaskRun partialExplainRun = buildMVTaskRun(mv, DB_NAME);
                    ExecuteOption partialOption = new ExecuteOption(partialExplainRun.getTask());
                    partialOption.getTaskRunProperties().put(TaskRun.FORCE, "true");
                    partialOption.getTaskRunProperties().put(TaskRun.PARTITION_START, "2021-05-15");
                    partialOption.getTaskRunProperties().put(TaskRun.PARTITION_END, "2021-05-16");
                    String partialPlan = explainMVRefreshExecPlan(mv, partialOption,
                            "explain refresh materialized view test.mv_mirror_explain " +
                                    "partition start (\"2021-05-15\") end (\"2021-05-16\") force;");
                    Assertions.assertNotNull(partialPlan);
                    Assertions.assertEquals(dailyBefore, mv.getRangePartitionMap().getPartitionNames(),
                            "partial-range EXPLAIN reshaped the partitions");

                    // Real bounded refresh covering the whole month applies the replacement.
                    TaskRun taskRun = buildBoundedRun(mv, "2021-05-01", "2021-06-01", true);
                    Assertions.assertEquals(Constants.TaskRunState.SUCCESS, taskRun.executeTaskRun(),
                            "bounded refresh of the whole component did not succeed");
                    Assertions.assertEquals(Sets.newHashSet("p20210501_20210601"),
                            mv.getRangePartitionMap().getPartitionNames());
                    Assertions.assertTrue(mv.isActive(), "mv inactive: " + mv.getInactiveReason());
                });
    }

    /**
     * A user-bounded refresh spanning May + half of June fails upfront during diff before ANY partition drop
     * happens — so May's populated daily partitions are never destroyed when June is partially overlapped.
     */
    @Test
    public void testBoundedRefreshPartiallyOverlappingShapeChangeRejectedBeforeAnyDrop() throws Exception {
        starRocksAssert.withTable(createTableSql("mirror_partial_reject1", MAY_RANGE, JUNE_RANGE));
        executeInsertSql(connectContext,
                "insert into mirror_partial_reject1 partition(p202105) values('2021-05-06', 1, 1);");
        executeInsertSql(connectContext,
                "insert into mirror_partial_reject1 partition(p202106) values('2021-06-06', 1, 2);");
        starRocksAssert.withMaterializedView(
                createDayPartitionMvSql("mv_mirror_partial_reject", "mirror_partial_reject1", false),
                (mvName) -> {
                    MaterializedView mv = getMv(DB_NAME, (String) mvName);
                    refreshMV(DB_NAME, mv);
                    Set<String> dailyBefore = Set.copyOf(mv.getRangePartitionMap().getPartitionNames());
                    Assertions.assertEquals(61, dailyBefore.size());

                    starRocksAssert.alterMvProperties(
                            "ALTER MATERIALIZED VIEW test.mv_mirror_partial_reject " +
                                    "SET ('enable_mv_mirror_base_partition' = 'true')");

                    // [May 1, June 16) fully covers May but only partially overlaps June: must throw BEFORE
                    // dropping May's daily partitions.
                    TaskRun taskRun = buildBoundedRun(mv, "2021-05-01", "2021-06-16", true);
                    DmlException rejected = Assertions.assertThrows(DmlException.class, taskRun::executeTaskRun);
                    Assertions.assertTrue(rejected.getMessage().contains("partially overlaps"),
                            rejected.getMessage());
                    Assertions.assertEquals(dailyBefore, mv.getRangePartitionMap().getPartitionNames(),
                            "no partition may be dropped when partial overlap is rejected upfront");
                    Assertions.assertTrue(mv.isActive(), "mv inactive: " + mv.getInactiveReason());
                });
    }

    /**
     * An auto-generated continuation batch (START_TASK_RUN_ID set) silently leaves partially overlapped
     * components untouched instead of aborting the batch chain.
     */
    @Test
    public void testAutoGeneratedBatchPartiallyOverlappingShapeChangeKeepsExistingLayout() throws Exception {
        starRocksAssert.withTable(createTableSql("mirror_batch_partial1", MAY_RANGE));
        executeInsertSql(connectContext,
                "insert into mirror_batch_partial1 partition(p202105) values('2021-05-02', 1, 1);");
        starRocksAssert.withMaterializedView(
                createDayPartitionMvSql("mv_mirror_batch_partial", "mirror_batch_partial1", false),
                (mvName) -> {
                    MaterializedView mv = getMv(DB_NAME, (String) mvName);
                    Assertions.assertEquals(Constants.TaskRunState.SUCCESS,
                            buildBoundedRun(mv, "2021-05-01", "2021-05-03", true).executeTaskRun());

                    starRocksAssert.alterMvProperties(
                            "ALTER MATERIALIZED VIEW test.mv_mirror_batch_partial " +
                                    "SET ('enable_mv_mirror_base_partition' = 'true')");
                    Set<String> eagerDays = Sets.newHashSet("p20210501_20210502", "p20210502_20210503");

                    TaskRun batchRun = buildBoundedRun(mv, "2021-05-02", "2021-05-16", true);
                    batchRun.getProperties().put(TaskRun.START_TASK_RUN_ID, UUIDUtil.genUUID().toString());
                    Assertions.assertEquals(Constants.TaskRunState.SUCCESS, batchRun.executeTaskRun());
                    MVTaskRunExtraMessage extraMessage =
                            getPartitionBasedRefreshProcessor(batchRun).getMVTaskRunExtraMessage();
                    Assertions.assertTrue(extraMessage.getMvPartitionsToRefresh().contains("p20210502_20210503"));
                    Assertions.assertEquals(eagerDays, mv.getRangePartitionMap().getPartitionNames());
                    Assertions.assertTrue(mv.isActive(), "mv inactive: " + mv.getInactiveReason());
                });
    }

    private TaskRun buildBoundedRun(MaterializedView mv, String start, String end, boolean force) {
        TaskRun taskRun = buildMVTaskRun(mv, DB_NAME);
        if (force) {
            taskRun.getProperties().put(TaskRun.FORCE, "true");
        }
        taskRun.getProperties().put(TaskRun.PARTITION_START, start);
        taskRun.getProperties().put(TaskRun.PARTITION_END, end);
        taskRun.initStatus(UUIDUtil.genUUID().toString(), System.currentTimeMillis());
        return taskRun;
    }
}
