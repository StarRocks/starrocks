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

package com.starrocks.sql.optimizer.rule.transformation.materialization;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.starrocks.catalog.BaseTableInfo;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.MvPlanContext;
import com.starrocks.catalog.MvRefreshArbiter;
import com.starrocks.catalog.MvUpdateInfo;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.mv.MVTimelinessArbiter;
import com.starrocks.common.FeConstants;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.schema.MTable;
import com.starrocks.sql.optimizer.MaterializationContext;
import com.starrocks.sql.optimizer.MvRewritePreprocessor;
import com.starrocks.sql.optimizer.MvRewritePreprocessor.MvCopyFailurePolicy;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.plan.PlanTestBase;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.utframe.StarRocksAssert;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;

public class MvTransparentRewriteWithOlapTableTest extends MVTestBase {
    private static MTable m1;
    private static MTable m2;
    private static MTable m3;
    private static String t1;
    private static String t2;
    private static String t3;
    private static String R2;

    @BeforeAll
    public static void beforeClass() throws Exception {
        MVTestBase.beforeClass();
        FeConstants.setLengthForVarchar = false;

        connectContext.getSessionVariable().setMaterializedViewRewriteMode("force");
        m1 = new MTable("m1", "k1",
                ImmutableList.of(
                        "k1 INT",
                        "k2 string",
                        "v1 INT",
                        "v2 INT",
                        "v3 string"
                ),
                "k1",
                ImmutableList.of(
                        "PARTITION `p1` VALUES LESS THAN ('3')",
                        "PARTITION `p2` VALUES LESS THAN ('6')",
                        "PARTITION `p3` VALUES LESS THAN ('9')"
                )
        );
        m2 = new MTable("m2", "k1",
                ImmutableList.of(
                        "k1 INT",
                        "k2 string",
                        "v1 INT",
                        "v2 INT",
                        "v3 string"
                ),
                "k1",
                ImmutableList.of(
                        "PARTITION `p1` VALUES LESS THAN ('3')",
                        "PARTITION `p2` VALUES LESS THAN ('6')",
                        "PARTITION `p3` VALUES LESS THAN ('9')"
                )
        );
        m3 = new MTable("m3", "k1",
                ImmutableList.of(
                        "k1 INT",
                        "k2 string",
                        "v1 INT",
                        "v2 TINYINT",
                        "v3 char(20)",
                        "v4 varchar(20)"
                ),
                "k1",
                ImmutableList.of(
                        "PARTITION `p1` VALUES LESS THAN ('3')",
                        "PARTITION `p2` VALUES LESS THAN ('6')",
                        "PARTITION `p3` VALUES LESS THAN ('9')"
                )
        );

        // table whose partitions have multiple values
        t1 = "CREATE TABLE t1 (\n" +
                "      id BIGINT,\n" +
                "      age SMALLINT,\n" +
                "      dt VARCHAR(10),\n" +
                "      province VARCHAR(64) not null\n" +
                ")\n" +
                "DUPLICATE KEY(id)\n" +
                "PARTITION BY LIST (province) (\n" +
                "     PARTITION p1 VALUES IN (\"beijing\",\"chongqing\") ,\n" +
                "     PARTITION p2 VALUES IN (\"guangdong\") \n" +
                ")\n" +
                "DISTRIBUTED BY RANDOM\n";

        // table whose partitions have only single values
        t2 = "CREATE TABLE t2 (\n" +
                "      id BIGINT,\n" +
                "      age SMALLINT,\n" +
                "      dt VARCHAR(10),\n" +
                "      province VARCHAR(64) not null\n" +
                ")\n" +
                "DUPLICATE KEY(id)\n" +
                "PARTITION BY LIST (province) (\n" +
                "     PARTITION p1 VALUES IN (\"beijing\") ,\n" +
                "     PARTITION p2 VALUES IN (\"guangdong\") \n" +
                ")\n" +
                "DISTRIBUTED BY RANDOM\n";
        // table whose partitions have multi columns
        t3 = "CREATE TABLE t3 (\n" +
                "      id BIGINT,\n" +
                "      age SMALLINT,\n" +
                "      dt VARCHAR(10) not null,\n" +
                "      province VARCHAR(64) not null\n" +
                ")\n" +
                "DUPLICATE KEY(id)\n" +
                "PARTITION BY LIST (province, dt) (\n" +
                "     PARTITION p1 VALUES IN ((\"beijing\", \"2024-01-01\")),\n" +
                "     PARTITION p2 VALUES IN ((\"guangdong\", \"2024-01-01\")), \n" +
                "     PARTITION p3 VALUES IN ((\"beijing\", \"2024-01-02\")),\n" +
                "     PARTITION p4 VALUES IN ((\"guangdong\", \"2024-01-02\")) \n" +
                ")\n" +
                "DISTRIBUTED BY RANDOM\n";

        // partition table by partition expression
        R2 = "CREATE TABLE r2 \n" +
                "(\n" +
                "    dt datetime,\n" +
                "    k2 int,\n" +
                "    v1 int \n" +
                ")\n" +
                "PARTITION BY date_trunc('day', dt)\n" +
                "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                "PROPERTIES('replication_num' = '1');";
    }

    private void withTablePartitionsV2(String tableName) {
        addRangePartition(tableName, "p1", "2024-01-29", "2024-01-30");
        addRangePartition(tableName, "p2", "2024-01-30", "2024-01-31");
        addRangePartition(tableName, "p3", "2024-01-31", "2024-02-01");
        addRangePartition(tableName, "p4", "2024-02-01", "2024-02-02");
    }

    private void withPartialScanMv(StarRocksAssert.ExceptionRunnable runner) {
        starRocksAssert.withTable(m1, () -> {
            cluster.runSql("test", "insert into m1 values (1,1,1,1,1), (4,2,1,1,1);");
            starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv0 " +
                            " PARTITION BY (k1) " +
                            " DISTRIBUTED BY HASH(k1) " +
                            " REFRESH DEFERRED MANUAL " +
                            " PROPERTIES (\n" +
                            " 'transparent_mv_rewrite_mode' = 'true'" +
                            " ) " +
                            " AS SELECT k1, k2, v1, v2 from m1;",
                    (obj) -> {
                        String mvName = (String) obj;
                        starRocksAssert.refreshMvPartition(String.format("REFRESH MATERIALIZED VIEW mv0 \n" +
                                "PARTITION START ('%s') END ('%s')", "1", "3"));
                        MaterializedView mv1 = getMv("test", mvName);
                        Set<String> mvNames = mv1.getPartitionNames();
                        Assertions.assertEquals("[p1]", mvNames.toString());
                        runner.run();
                    });
        });
    }

    private void withPartialAggregateMv(StarRocksAssert.ExceptionRunnable runner) {
        starRocksAssert.withTable(m1, () -> {
            cluster.runSql("test", "insert into m1 values (1,1,1,1,1), (4,2,1,1,1);");
            starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv0 " +
                            " PARTITION BY (k1) " +
                            " DISTRIBUTED BY HASH(k1) " +
                            " REFRESH DEFERRED MANUAL " +
                            " PROPERTIES (\n" +
                            " 'transparent_mv_rewrite_mode' = 'true'" +
                            " ) " +
                            " AS SELECT k1, k2, sum(v1) as agg1, count(v2) as agg2 from m1 group by k1, k2;",
                    () -> {
                        starRocksAssert.refreshMvPartition(String.format("REFRESH MATERIALIZED VIEW mv0 \n" +
                                "PARTITION START ('%s') END ('%s')", "1", "3"));
                        MaterializedView mv1 = getMv("test", "mv0");
                        Set<String> mvNames = mv1.getPartitionNames();
                        Assertions.assertEquals("[p1]", mvNames.toString());

                        runner.run();
                    });
        });
    }

    private void withPartialJoinMv(StarRocksAssert.ExceptionRunnable runner) {
        starRocksAssert.withMTables(ImmutableList.of(m1, m2), () -> {
            cluster.runSql("test", "insert into m1 values (1,1,1,1,1), (4,2,1,1,1);");
            cluster.runSql("test", "insert into m2 values (1,1,1,1,1), (4,2,1,1,1);");
            starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv0 " +
                            " PARTITION BY (k1) " +
                            " DISTRIBUTED BY HASH(k1) " +
                            " REFRESH DEFERRED MANUAL " +
                            " PROPERTIES (\n" +
                            " 'transparent_mv_rewrite_mode' = 'true'" +
                            " ) " +
                            " AS SELECT m1.k1, m1.k2, sum(m1.v1), sum(m2.v2) " +
                            "from m1 join m2 on m1.k1=m2.k1 group by m1.k1, m1.k2;",
                    () -> {
                        starRocksAssert.refreshMvPartition(String.format("REFRESH MATERIALIZED VIEW mv0 \n" +
                                "PARTITION START ('%s') END ('%s')", "1", "3"));
                        MaterializedView mv1 = getMv("test", "mv0");
                        Set<String> mvNames = mv1.getPartitionNames();
                        Assertions.assertEquals("[p1]", mvNames.toString());

                        runner.run();
                    });
        });
    }

    @Test
    public void testTransparentRewriteWithScanMv() {
        withPartialScanMv(() -> {
            // no compensate rewrite
            {
                String[] sqls = {
                        "SELECT * from mv0 where k1=1",
                };
                for (String query : sqls) {
                    String plan = getFragmentPlan(query);
                    PlanTestBase.assertContains(plan, ":UNION");
                    PlanTestBase.assertContains(plan, "mv0");
                }
            }

            // transparent union rewrite
            {
                String[] sqls = {
                        "SELECT * from mv0 where k1<6 and k2 like 'a%'",
                        "SELECT * from mv0 where k1 != 3 and k2 like 'a%'",
                        "SELECT * from mv0 where k1 > 0 and k2 like 'a%'",
                        "SELECT * from mv0 where k1>1 and k2 like 'a%'",
                        "SELECT * from mv0 where k1>0 and k2 like 'a%'",
                };
                for (String query : sqls) {
                    String plan = getFragmentPlan(query);
                    PlanTestBase.assertContains(plan, ":UNION", ": mv0", ": m1");
                }
            }
        });
    }

    @Test
    public void testTransparentRewritePreservesSemanticsWhenMvCopyLockFails() {
        withPartialScanMv(() -> {
            MaterializedView mv = getMv("test", "mv0");
            long mvDbId = mv.getDbId();
            long mvTableId = mv.getId();
            new MockUp<Locker>() {
                @Mock
                public boolean tryLockTableWithIntensiveDbLock(Invocation invocation, Long dbId, Long tableId,
                                                               LockType lockType, long timeout, TimeUnit unit) {
                    if (lockType == LockType.READ && mvDbId == dbId && mvTableId == tableId) {
                        return false;
                    }
                    return invocation.proceed(dbId, tableId, lockType, timeout, unit);
                }
            };

            String plan = getFragmentPlan("SELECT * from mv0 where k1<6 and k2 like 'a%'");
            PlanTestBase.assertContains(plan, ":UNION");
            PlanTestBase.assertContains(plan, "mv0");
            PlanTestBase.assertContains(plan, "m1");
        });
    }

    @Test
    public void testTransparentRewriteBuildContextFailureFallsBackToOriginalScan() {
        withPartialScanMv(() -> {
            new MockUp<MvRewritePreprocessor>() {
                @Mock
                public MaterializationContext buildMaterializationContext(OptimizerContext context,
                                                                         MaterializedView mv,
                                                                         MvPlanContext mvPlanContext,
                                                                         MvUpdateInfo mvUpdateInfo,
                                                                         Set<Table> queryTables,
                                                                         int level,
                                                                         MvCopyFailurePolicy copyFailurePolicy) {
                    return null;
                }
            };

            String plan = getFragmentPlan("SELECT * from mv0 where k1<6 and k2 like 'a%'");
            PlanTestBase.assertNotContains(plan, ":UNION");
            PlanTestBase.assertContains(plan, "mv0");
        });
    }

    @Test
    public void testTransparentRewriteRedirectsToDefinedQueryWhenTimelinessCheckFails() {
        withPartialScanMv(() -> {
            // A metadata race (a base partition dropped mid-check, say) fails the timeliness check with an NPE or a
            // CME. Only p1 of mv0 is fresh, so scanning mv0 as it is would miss the rows of p2.
            new MockUp<MvRefreshArbiter>() {
                @Mock
                public MvUpdateInfo getMVTimelinessUpdateInfo(MaterializedView mv,
                                                              MVTimelinessArbiter.QueryRewriteParams params) {
                    throw new NullPointerException("partition p2 was dropped mid-check");
                }
            };

            String plan = getFragmentPlan("SELECT * from mv0 where k1<6 and k2 like 'a%'");
            PlanTestBase.assertContains(plan, ": m1");
            PlanTestBase.assertNotContains(plan, ": mv0");

            // The defined query has no equivalent of PARTITION(p1): it would read p2 of m1 as well.
            plan = getFragmentPlan("SELECT * from mv0 PARTITION(p1) where k1<6 and k2 like 'a%'");
            PlanTestBase.assertContains(plan, ": mv0");
            PlanTestBase.assertNotContains(plan, ": m1");

            // Nor of BEFORE: it would read the current rows of m1 instead of the requested snapshot.
            plan = getFragmentPlan("SELECT * from mv0 BEFORE '1234567' where k1<6 and k2 like 'a%'");
            PlanTestBase.assertContains(plan, ": mv0");
            PlanTestBase.assertNotContains(plan, ": m1");
        });
    }

    @Test
    public void testTransparentRewriteScansMvAsItIsWhenABaseTableIsDropped() {
        withPartialScanMv(() -> {
            // A dropped base table fails the timeliness check, and would fail the defined query too: keep serving the
            // data the MV holds, as before the defined-query fallback.
            new MockUp<MvRefreshArbiter>() {
                @Mock
                public MvUpdateInfo getMVTimelinessUpdateInfo(MaterializedView mv,
                                                              MVTimelinessArbiter.QueryRewriteParams params) {
                    throw new RuntimeException("Failed to get table [m1]");
                }
            };
            new MockUp<MvUtils>() {
                @Mock
                public Optional<Table> getTable(BaseTableInfo baseTableInfo) {
                    return Optional.empty();
                }
            };

            String plan = getFragmentPlan("SELECT * from mv0 where k1<6 and k2 like 'a%'");
            PlanTestBase.assertContains(plan, ": mv0");
            PlanTestBase.assertNotContains(plan, ": m1");
        });
    }

    @Test
    public void testTransparentRewriteRedirectsToDefinedQueryWhenABaseTableLookupFails() {
        withPartialScanMv(() -> {
            // A failed lookup (an HMS timeout, say) does not prove the base table is gone, and only p1 of mv0 is
            // fresh: redirect to the defined query rather than serve stale data.
            new MockUp<MvRefreshArbiter>() {
                @Mock
                public MvUpdateInfo getMVTimelinessUpdateInfo(MaterializedView mv,
                                                              MVTimelinessArbiter.QueryRewriteParams params) {
                    throw new RuntimeException("metastore timed out");
                }
            };
            new MockUp<MvUtils>() {
                @Mock
                public Optional<Table> getTable(BaseTableInfo baseTableInfo) {
                    throw new RuntimeException("metastore timed out");
                }
            };

            String plan = getFragmentPlan("SELECT * from mv0 where k1<6 and k2 like 'a%'");
            PlanTestBase.assertContains(plan, ": m1");
            PlanTestBase.assertNotContains(plan, ": mv0");
        });
    }

    @Test
    public void testTransparentRewriteKeepsNarrowedAndSnapshotScansAsWritten() {
        withPartialScanMv(() -> {
            // Only p1 of mv0 is fresh, so a transparent plan unions mv0 with p2 of m1. PARTITION(p1) reads only the
            // fresh partition: scanned as written, it neither loses rows nor reads p2.
            // The timeliness is computed on the MV in the catalog, never on the planner's copy of it: the result can
            // be cached across queries, and the copy may predate a partition drop.
            MaterializedView catalogMv = getMv("test", "mv0");
            List<MaterializedView> checkedMvs = new ArrayList<>();
            new MockUp<MvRefreshArbiter>() {
                @Mock
                public MvUpdateInfo getMVTimelinessUpdateInfo(Invocation invocation, MaterializedView checkedMv,
                                                              MVTimelinessArbiter.QueryRewriteParams params) {
                    checkedMvs.add(checkedMv);
                    return invocation.proceed(checkedMv, params);
                }
            };
            String plan = getFragmentPlan("SELECT * from mv0 PARTITION(p1) where k1<6");
            Assertions.assertFalse(checkedMvs.isEmpty());
            for (MaterializedView checkedMv : checkedMvs) {
                Assertions.assertSame(catalogMv, checkedMv, "the timeliness was computed on a copy of the MV");
            }
            PlanTestBase.assertContains(plan, ": mv0");
            PlanTestBase.assertNotContains(plan, ":UNION");
            PlanTestBase.assertNotContains(plan, ": m1");

            // Once p1 is stale too, scanning it as written would miss the new rows: it is still compensated.
            cluster.runSql("test", "insert into m1 values (2,2,2,2,2);");
            PlanTestBase.assertContains(getFragmentPlan("SELECT * from mv0 PARTITION(p1) where k1<6"), ": m1");

            // With the whole MV fresh, no restriction loses anything when scanned as written, and none of them has
            // an equivalent in a transparent plan.
            starRocksAssert.refreshMvPartition("REFRESH MATERIALIZED VIEW mv0 PARTITION START ('1') END ('9')");
            long tabletId = getMv("test", "mv0").getPartition("p1").getDefaultPhysicalPartition()
                    .getLatestBaseIndex().getTablets().get(0).getId();
            String[] sqls = {
                    "SELECT * from mv0 PARTITION(p1) where k1<6",
                    "SELECT * from mv0 TABLET(" + tabletId + ") where k1<6",
                    "SELECT * from mv0 BEFORE '1234567' where k1<6",
            };
            for (String query : sqls) {
                plan = getFragmentPlan(query);
                PlanTestBase.assertContains(plan, ": mv0");
                PlanTestBase.assertNotContains(plan, ":UNION");
                PlanTestBase.assertNotContains(plan, ": m1");
            }
        });
    }

    @Test
    public void testTransparentRewriteDoesNotTrustAResetVersionMapForARestrictedScan() {
        starRocksAssert.withTable(m1, () -> {
            cluster.runSql("test", "insert into m1 values (1,1,1,1,1), (4,2,1,1,1);");
            starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv_np " +
                            " DISTRIBUTED BY HASH(k1) " +
                            " REFRESH DEFERRED MANUAL " +
                            " PROPERTIES ('transparent_mv_rewrite_mode' = 'true') " +
                            " AS SELECT k1, k2, v1, v2 from m1;",
                    () -> {
                        starRocksAssert.refreshMV("REFRESH MATERIALIZED VIEW mv_np with sync mode");
                        // The base table is emptied and the MV's version map reset, as an ALTER VIEW does: the
                        // timeliness check ignores partitions never written to and finds nothing to refresh, but the
                        // MV still holds the old rows. Without recorded versions nothing is known to be fresh, so the
                        // restricted scan is not read as written.
                        cluster.runSql("test", "truncate table m1;");
                        MaterializedView mv = getMv("test", "mv_np");
                        mv.getRefreshScheme().getAsyncRefreshContext().clearVisibleVersionMap();
                        long tabletId = mv.getPartitions().iterator().next().getDefaultPhysicalPartition()
                                .getLatestBaseIndex().getTablets().get(0).getId();
                        String plan = getFragmentPlan("SELECT * from mv_np TABLET(" + tabletId + ") where k1<6");
                        PlanTestBase.assertContains(plan, ": m1");
                    });
        });
    }

    @Test
    public void testTransparentRewriteWithScanMvAndAggQuery() {
        withPartialScanMv(() -> {
            {
                String[] sqls = {
                        "SELECT k1, k2 from mv0 where k1=1 ",
                        "SELECT k1, k2 from mv0 where k1<3 ",
                        "SELECT k1, k2 from mv0 where k1<=2 ",
                };
                for (String query : sqls) {
                    String plan = getFragmentPlan(query);
                    PlanTestBase.assertContains(plan, ":UNION");
                    PlanTestBase.assertContains(plan, "mv0");
                }
            }

            {
                String[] sqls = {
                        "SELECT k1, k2 from mv0 where k1<6 and k2 like 'a%' ",
                        "SELECT k1, k2 from mv0 where k1!=3 and k2 like 'a%' ",
                        "SELECT k1, k2 from mv0 where k1>0 and k2 like 'a%' ",
                        "SELECT k1, k2 from mv0 where k1>1 and k2 like 'a%' ",
                        "SELECT k1, k2 from mv0 where k1<6 and k2 like 'a%' ",
                        "SELECT k1, k2 from mv0 where k1+1<6 and k2 like 'a%' ",
                };
                for (String query : sqls) {
                    String plan = getFragmentPlan(query);
                    PlanTestBase.assertContains(plan, ":UNION", ": mv0", ": m1");
                }
            }
        });
    }

    @Test
    public void testTransparentRewriteWithAggMv() {
        withPartialAggregateMv(() -> {
            {
                String[] sqls = {
                        "SELECT * from mv0 where k1=1 ",
                        "SELECT * from mv0 where k1<3 ",
                        "SELECT * from mv0 where k1<=2",
                };
                for (String query : sqls) {
                    String plan = getFragmentPlan(query);
                    PlanTestBase.assertContains(plan, ":UNION");
                    PlanTestBase.assertContains(plan, "mv0");
                }
            }

            {
                String[] sqls = {
                        "SELECT * from mv0 where k1<6 and k2 like 'a%' ",
                        "SELECT k1, k2 from mv0 where k1!=3 and k2 like 'a%' ",
                        "SELECT k1, k2 from mv0 where k1>0 and k2 like 'a%' ",
                        "SELECT k1, k2 from mv0 where k1>1 and k2 like 'a%' ",
                        "SELECT k1, k2 from mv0 where k1<6 and k2 like 'a%' ",
                        "SELECT k1, k2 from mv0 where k1+1<6 and k2 like 'a%' ",
                };
                for (String query : sqls) {
                    String plan = getFragmentPlan(query);
                    PlanTestBase.assertContains(plan, ":UNION", ": mv0", ": m1");
                }
            }
        });
    }

    @Test
    public void testTransparentRewriteWithJoinMv() {
        withPartialJoinMv(() -> {
            {
                String[] sqls = {
                        "SELECT * from mv0 where k1=1",
                };
                for (String query : sqls) {
                    String plan = getFragmentPlan(query);
                    PlanTestBase.assertContains(plan, ":UNION");
                    PlanTestBase.assertContains(plan, "mv0");
                }
            }

            {
                String[] sqls = {
                        "SELECT * from mv0 where k1 >= 1",
                        "SELECT * from mv0 where k1 >= 1 and k2 like 'a% ",
                        "SELECT * from mv0 where k1 <= 6 and k2 like 'a% ",
                        "SELECT * from mv0 where k1 + 1>= 1 and k2 like 'a% ",
                };
                for (String query : sqls) {
                    String plan = getFragmentPlan(query);
                    PlanTestBase.assertContains(plan, ":UNION", ": mv0", ": m1");
                }
            }
        });
    }

    @Test
    public void testJoin2() {
        starRocksAssert.withMTables(ImmutableList.of(m1, m2), () -> {
            // only update the non ref table, transparent plan should also works too
            cluster.runSql("test", "insert into m2 values (1,1,1,1,1), (4,2,1,1,1);");
            starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv0 " +
                            " PARTITION BY (k1) " +
                            " DISTRIBUTED BY HASH(k1) " +
                            " REFRESH DEFERRED MANUAL " +
                            " PROPERTIES (\n" +
                            " 'transparent_mv_rewrite_mode' = 'true'" +
                            " ) " +
                            " AS SELECT m1.k1, m1.k2, sum(m1.v1), sum(m2.v2) " +
                            "from m1 join m2 on m1.k1=m2.k1 group by m1.k1, m1.k2;",
                    () -> {
                        starRocksAssert.refreshMvPartition(String.format("REFRESH MATERIALIZED VIEW mv0 \n" +
                                "PARTITION START ('%s') END ('%s')", "1", "3"));
                        MaterializedView mv1 = getMv("test", "mv0");
                        Set<String> mvNames = mv1.getPartitionNames();
                        Assertions.assertEquals("[p1]", mvNames.toString());

                        {
                            String[] sqls = {
                                    "SELECT * from mv0 where k1=1"
                            };
                            for (String query : sqls) {
                                String plan = getFragmentPlan(query);
                                PlanTestBase.assertContains(plan, ":UNION", "mv0");
                                // all data can be queried from mv0
                                PlanTestBase.assertContains(plan, "     TABLE: m1\n" +
                                        "     PREAGGREGATION: ON\n" +
                                        "     PREDICATES: 13: k1 = 1, 13: k1 IS NOT NULL\n" +
                                        "     partitions=0/3");
                                PlanTestBase.assertContains(plan, "     TABLE: mv0\n" +
                                        "     PREAGGREGATION: ON\n" +
                                        "     PREDICATES: 9: k1 = 1\n" +
                                        "     partitions=1/1\n");
                            }
                        }
                        {
                            String[] sqls = {
                                    "SELECT * from mv0 where k1 !=1 or k2 < 10",
                                    "SELECT * from mv0 where k1 !=1 or k2 < 10 union select * from mv0 where k1 = 1",
                            };
                            for (String query : sqls) {
                                String plan = getFragmentPlan(query);
                                PlanTestBase.assertContains(plan, ":UNION", "mv0");
                            }
                        }
                    });
        });
    }

    private void withPartialSetOperator(StarRocksAssert.ExceptionRunnable runner,
                                        String setOperator) {
        starRocksAssert.withMTables(ImmutableList.of(m1, m2), () -> {
            cluster.runSql("test", "insert into m1 values (1,1,1,1,1);");
            cluster.runSql("test", "insert into m2 values (4,2,1,1,1);");
            starRocksAssert.withMaterializedView((String.format("CREATE MATERIALIZED VIEW mv0 " +
                                    " PARTITION BY (k1) " +
                                    " DISTRIBUTED BY HASH(k1) " +
                                    " REFRESH DEFERRED MANUAL " +
                                    " PROPERTIES (\n" +
                                    " 'transparent_mv_rewrite_mode' = 'true'" +
                                    " ) AS" +
                                    " select * from (SELECT m1.k1, m1.k2, sum(m1.v1), sum(m2.v2) from m1 join m2 on m1.k1=m2.k1" +
                                    "   group by m1.k1, m1.k2" +
                                    " %s " +
                                    " SELECT m1.k1, m1.k2, sum(m1.v1), sum(m2.v2) from m1 join m2 on m1.k1=m2.k1    " +
                                    "   group by m1.k1, m1.k2 ) t order by k1, k2;",
                            setOperator)),
                    () -> {
                        starRocksAssert.refreshMvPartition(String.format("REFRESH MATERIALIZED VIEW mv0 \n" +
                                "PARTITION START ('%s') END ('%s')", "1", "3"));
                        MaterializedView mv1 = getMv("test", "mv0");
                        Set<String> mvNames = mv1.getPartitionNames();
                        Assertions.assertEquals("[p1]", mvNames.toString());

                        runner.run();
                    });
        });
    }

    @Test
    public void testTransparentRewriteWithSetOperators1() {
        final Set<String> setOps = ImmutableSet.of("UNION", "INTERSECT", "EXCEPT");
        for (String setOp : setOps) {
            withPartialSetOperator(() -> {
                {
                    String[] sqls = {
                            "SELECT * from mv0 where k1=1",
                    };
                    for (String query : sqls) {
                        String plan = getFragmentPlan(query);
                        PlanTestBase.assertContains(plan, ":UNION", "mv0");
                    }
                }

                {
                    String[] sqls = {
                            "SELECT * from mv0 where k1 >= 1",
                            "SELECT * from mv0 where k1 >= 1 and k2 like 'a% ",
                            "SELECT * from mv0 where k1 <= 6 and k2 like 'a% ",
                            "SELECT * from mv0 where k1 + 1>= 1 and k2 like 'a% "
                    };
                    for (String query : sqls) {
                        String plan = getFragmentPlan(query);
                        PlanTestBase.assertContains(plan, ":UNION", ": mv0", ": m1");
                    }
                }
            }, setOp);
        }
    }

    @Test
    public void testTransparentRewriteWithSetOperators2() {
        starRocksAssert.withMTables(ImmutableList.of(m1, m2), () -> {
            cluster.runSql("test", "insert into m1 values (1,1,1,1,1);");
            cluster.runSql("test", "insert into m2 values (4,2,1,1,1);");
            starRocksAssert.withMaterializedView((String.format("CREATE MATERIALIZED VIEW mv0 " +
                                    " PARTITION BY (k1) " +
                                    " DISTRIBUTED BY HASH(k1) " +
                                    " REFRESH DEFERRED MANUAL " +
                                    " PROPERTIES (\n" +
                                    " 'transparent_mv_rewrite_mode' = 'true'" +
                                    " ) AS" +
                                    " select * from (SELECT k1, sum(v1) as num from m1 group by k1" +
                                    " %s " +
                                    " SELECT k1, sum(v1) as num from m2 group by k1) t order by k1;",
                            "UNION ALL")),
                    () -> {
                        starRocksAssert.refreshMvPartition(String.format("REFRESH MATERIALIZED VIEW mv0 \n" +
                                "PARTITION START ('%s') END ('%s')", "1", "3"));
                        MaterializedView mv1 = getMv("test", "mv0");
                        Set<String> mvNames = mv1.getPartitionNames();
                        Assertions.assertEquals("[p1]", mvNames.toString());

                        {
                            String[] sqls = {
                                    "SELECT * from mv0 where k1=1",
                            };
                            for (String query : sqls) {
                                String plan = getFragmentPlan(query);
                                PlanTestBase.assertContains(plan, ":UNION", "mv0");
                            }
                        }
                    });
        });
    }

    @Test
    public void testTransparentRewriteWithWindowOperator() {
        starRocksAssert.withTable(m1, () -> {
            cluster.runSql("test", "insert into m1 values (1,1,1,1,1), (4,2,1,1,1);");
            starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv0 " +
                            " PARTITION BY (k1) " +
                            " DISTRIBUTED BY HASH(k1) " +
                            " REFRESH DEFERRED MANUAL " +
                            " PROPERTIES (\n" +
                            " 'transparent_mv_rewrite_mode' = 'true'" +
                            " ) " +
                            " AS SELECT k1, k2, sum(v1) over (partition by k1 order by k2) as agg1 from m1 ;",
                    () -> {
                        starRocksAssert.refreshMvPartition(String.format("REFRESH MATERIALIZED VIEW mv0 \n" +
                                "PARTITION START ('%s') END ('%s')", "1", "3"));
                        MaterializedView mv1 = getMv("test", "mv0");
                        Set<String> mvNames = mv1.getPartitionNames();
                        Assertions.assertEquals("[p1]", mvNames.toString());
                        String[] sqls = {
                                "SELECT * from mv0 where k1=1",
                        };
                        for (String query : sqls) {
                            String plan = getFragmentPlan(query);
                            PlanTestBase.assertContains(plan, ":UNION");
                            PlanTestBase.assertContains(plan, "mv0");
                        }
                    });
        });
    }

    @Test
    public void testTransparentRewriteWithTopNLimit() {
        starRocksAssert.withTable(m1, () -> {
            cluster.runSql("test", "insert into m1 values (1,1,1,1,1), (4,2,1,1,1);");
            starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv0 " +
                            " PARTITION BY (k1) " +
                            " DISTRIBUTED BY HASH(k1) " +
                            " REFRESH DEFERRED MANUAL " +
                            " PROPERTIES (\n" +
                            " 'transparent_mv_rewrite_mode' = 'true'" +
                            " ) " +
                            " AS SELECT k1, k2, sum(v1) as agg1 from m1 group by k1, k2 order by k2, k1 limit 10 offset 1;",
                    () -> {
                        starRocksAssert.refreshMvPartition(String.format("REFRESH MATERIALIZED VIEW mv0 \n" +
                                "PARTITION START ('%s') END ('%s')", "1", "3"));
                        MaterializedView mv1 = getMv("test", "mv0");
                        Set<String> mvNames = mv1.getPartitionNames();
                        Assertions.assertEquals("[p1]", mvNames.toString());
                        String[] sqls = {
                                "SELECT k1, agg1 from mv0 where k1=1",
                        };
                        for (String query : sqls) {
                            String plan = getFragmentPlan(query, TExplainLevel.VERBOSE);
                            PlanTestBase.assertContains(plan, ":UNION");
                            PlanTestBase.assertContains(plan, "mv0");
                        }
                    });
        });
    }

    @Test
    public void testTransparentRewriteWithRepeat() {
        starRocksAssert.withTable(m1, () -> {
            cluster.runSql("test", "insert into m1 values (1,1,1,1,1), (4,2,1,1,1);");
            starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv0 " +
                            " PARTITION BY (k1) " +
                            " DISTRIBUTED BY HASH(k1) " +
                            " REFRESH DEFERRED MANUAL " +
                            " PROPERTIES (\n" +
                            " 'transparent_mv_rewrite_mode' = 'true'" +
                            " ) " +
                            " AS SELECT k1, k2, sum(v1) from m1 group by rollup(k1, k2) " +
                            " order by k2, k1 limit 10 offset 1;",
                    () -> {
                        starRocksAssert.refreshMvPartition(String.format("REFRESH MATERIALIZED VIEW mv0 \n" +
                                "PARTITION START ('%s') END ('%s')", "1", "3"));
                        MaterializedView mv1 = getMv("test", "mv0");
                        Set<String> mvNames = mv1.getPartitionNames();
                        Assertions.assertEquals("[p1]", mvNames.toString());
                        String[] sqls = {
                                "SELECT * from mv0 where k1=1",
                        };
                        for (String query : sqls) {
                            String plan = getFragmentPlan(query);
                            PlanTestBase.assertContains(plan, ":UNION");
                            PlanTestBase.assertContains(plan, "mv0");
                        }
                    });
        });
    }

    @Test
    public void testTransparentRewriteWithCTE() {
        starRocksAssert.withTable(m1, () -> {
            cluster.runSql("test", "insert into m1 values (1,1,1,1,1), (4,2,1,1,1);");
            starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv0 " +
                            " PARTITION BY (k1) " +
                            " DISTRIBUTED BY HASH(k1) " +
                            " REFRESH DEFERRED MANUAL " +
                            " PROPERTIES (\n" +
                            " 'transparent_mv_rewrite_mode' = 'true'" +
                            " ) " +
                            " AS with cte1 as (SELECT k1, k2, sum(v1) as agg1, count(v1) as agg2 from m1 " +
                            "group by rollup(k1, k2) order by k2, k1 limit 10 offset 1) " +
                            " select k1, count(distinct k2), count(distinct agg1), count(distinct agg2) from cte1 group by k1;",
                    () -> {
                        starRocksAssert.refreshMvPartition(String.format("REFRESH MATERIALIZED VIEW mv0 \n" +
                                "PARTITION START ('%s') END ('%s')", "1", "3"));
                        MaterializedView mv1 = getMv("test", "mv0");
                        Set<String> mvNames = mv1.getPartitionNames();
                        Assertions.assertEquals("[p1]", mvNames.toString());
                        String[] sqls = {
                                "SELECT * from mv0 where k1=1",
                        };
                        for (String query : sqls) {
                            String plan = getFragmentPlan(query);
                            PlanTestBase.assertContains(plan, ":UNION");
                            PlanTestBase.assertContains(plan, "mv0");
                        }
                    });
        });
    }

    @Test
    public void testTransparentRewriteWithValues() {
        starRocksAssert.withTable(m1, () -> {
            cluster.runSql("test", "insert into m1 values (1,1,1,1,1), (4,2,1,1,1);");
            starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv0 " +
                            " PARTITION BY (k1) " +
                            " DISTRIBUTED BY HASH(k1) " +
                            " REFRESH DEFERRED MANUAL " +
                            " PROPERTIES (\n" +
                            " 'transparent_mv_rewrite_mode' = 'true'" +
                            " ) " +
                            " AS with cte1 as (SELECT k1, k2, sum(v1) as agg1 from m1 group by k1, k2 " +
                            "   union all select cast('2023-01-01 00:00:00' as date) as k1, 'bb' as k2, 2 as agg1) " +
                            " select k1, count(distinct k2), count(distinct agg1) from cte1 group by k1;",
                    () -> {
                        starRocksAssert.refreshMvPartition(String.format("REFRESH MATERIALIZED VIEW mv0 \n" +
                                "PARTITION START ('%s') END ('%s')", "1", "3"));
                        MaterializedView mv1 = getMv("test", "mv0");
                        Set<String> mvNames = mv1.getPartitionNames();
                        Assertions.assertEquals("[p1]", mvNames.toString());
                        String[] sqls = {
                                "SELECT * from mv0 where k1=1",
                        };
                        for (String query : sqls) {
                            String plan = getFragmentPlan(query);
                            // The union branch of constants cannot be restricted to the stale partitions, compensating
                            // it would return its rows twice, so the mv's defined query is used.
                            PlanTestBase.assertContains(plan, "TABLE: m1");
                            PlanTestBase.assertNotContains(plan, "TABLE: mv0");
                        }
                    });
        });
    }

    @Test
    public void testTransparentRewriteWithTableFunctions() {
        starRocksAssert.withTable(m1, () -> {
            cluster.runSql("test", "insert into m1 values (1,1,1,1,1), (4,2,1,1,1);");
            starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv0 " +
                            " PARTITION BY (k1) " +
                            " DISTRIBUTED BY HASH(k1) " +
                            " REFRESH DEFERRED MANUAL " +
                            " PROPERTIES (\n" +
                            " 'transparent_mv_rewrite_mode' = 'true'" +
                            " ) " +
                            " AS select m1.*, unnest.* from m1, unnest(split(k2, ',')) unnest ;",
                    () -> {
                        starRocksAssert.refreshMvPartition(String.format("REFRESH MATERIALIZED VIEW mv0 \n" +
                                "PARTITION START ('%s') END ('%s')", "1", "3"));
                        MaterializedView mv1 = getMv("test", "mv0");
                        Set<String> mvNames = mv1.getPartitionNames();
                        Assertions.assertEquals("[p1]", mvNames.toString());
                        String[] sqls = {
                                "SELECT k1 from mv0 where k1=1",
                        };
                        for (String query : sqls) {
                            String plan = getFragmentPlan(query);
                            PlanTestBase.assertContains(plan, ":UNION");
                            PlanTestBase.assertContains(plan, "mv0");
                        }
                    });
        });
    }

    @Test
    public void testTransparentRewriteWithCharType1() {
        starRocksAssert.withTable(m3, () -> {
            cluster.runSql("test", "insert into m3 values (1,1,1,1,1,2), (4,2,1,1,1,1), (10,10,10,10,10,10);");
            starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv0 " +
                            " PARTITION BY (k1) " +
                            " DISTRIBUTED BY HASH(k1) " +
                            " REFRESH DEFERRED MANUAL " +
                            " PROPERTIES (\n" +
                            " 'transparent_mv_rewrite_mode' = 'true'" +
                            " ) " +
                            " AS select * from m3;",
                    () -> {
                        starRocksAssert.refreshMvPartition(String.format("REFRESH MATERIALIZED VIEW mv0 \n" +
                                "PARTITION START ('%s') END ('%s')", "1", "3"));
                        MaterializedView mv1 = getMv("test", "mv0");
                        Set<String> mvNames = mv1.getPartitionNames();
                        Assertions.assertEquals("[p1]", mvNames.toString());
                        String[] sqls = {
                                "SELECT * from mv0",
                                "SELECT * from mv0 where k1=1",
                        };
                        String[] expects = {
                                "  4:Project\n" +
                                        "  |  <slot 19> : 19: k1\n" +
                                        "  |  <slot 21> : 21: v1\n" +
                                        "  |  <slot 22> : 22: v2\n" +
                                        "  |  <slot 25> : CAST(20: k2 AS VARCHAR(65533))\n" +
                                        "  |  <slot 26> : CAST(23: v3 AS CHAR(20))\n" +
                                        "  |  <slot 27> : CAST(24: v4 AS VARCHAR(20))\n" +
                                        "  |  \n" +
                                        "  3:OlapScanNode\n" +
                                        "     TABLE: m3\n" +
                                        "     PREAGGREGATION: ON\n" +
                                        "     partitions=2/3",
                                "  4:Project\n" +
                                        "  |  <slot 19> : 19: k1\n" +
                                        "  |  <slot 21> : 21: v1\n" +
                                        "  |  <slot 22> : 22: v2\n" +
                                        "  |  <slot 25> : CAST(20: k2 AS VARCHAR(65533))\n" +
                                        "  |  <slot 26> : CAST(23: v3 AS CHAR(20))\n" +
                                        "  |  <slot 27> : CAST(24: v4 AS VARCHAR(20))\n" +
                                        "  |  \n" +
                                        "  3:OlapScanNode\n" +
                                        "     TABLE: m3\n" +
                                        "     PREAGGREGATION: ON\n" +
                                        "     PREDICATES: 19: k1 = 1"
                        };
                        int len = sqls.length;
                        for (int i = 0; i < len; i++) {
                            String query = sqls[i];
                            String plan = getFragmentPlan(query);
                            PlanTestBase.assertContains(plan, ":UNION");
                            PlanTestBase.assertContains(plan, "mv0");
                            PlanTestBase.assertContains(plan, expects[i]);
                        }
                    });
        });
    }

    @Test
    public void testTransparentRewriteWithCharType2() {
        starRocksAssert.withTable(m3, () -> {
            cluster.runSql("test", "insert into m3 values (1,1,1,1,1,2), (4,2,1,1,1,1), (10,10,10,10,10,10);");
            starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv0 " +
                            " PARTITION BY (k1) " +
                            " DISTRIBUTED BY HASH(k1) " +
                            " REFRESH DEFERRED MANUAL " +
                            " PROPERTIES (\n" +
                            " 'transparent_mv_rewrite_mode' = 'true'" +
                            " ) " +
                            " AS select * from m3 where v1 > 2;",
                    () -> {
                        starRocksAssert.refreshMvPartition(String.format("REFRESH MATERIALIZED VIEW mv0 \n" +
                                "PARTITION START ('%s') END ('%s')", "1", "3"));
                        MaterializedView mv1 = getMv("test", "mv0");
                        Set<String> mvNames = mv1.getPartitionNames();
                        Assertions.assertEquals("[p1]", mvNames.toString());
                        String[] sqls = {
                                "SELECT * from mv0",
                                "SELECT * from mv0 where v1 > 1",
                        };
                        String[] expects = {
                                "  4:Project\n" +
                                        "  |  <slot 19> : 19: k1\n" +
                                        "  |  <slot 21> : 21: v1\n" +
                                        "  |  <slot 22> : 22: v2\n" +
                                        "  |  <slot 25> : CAST(20: k2 AS VARCHAR(65533))\n" +
                                        "  |  <slot 26> : CAST(23: v3 AS CHAR(20))\n" +
                                        "  |  <slot 27> : CAST(24: v4 AS VARCHAR(20))\n" +
                                        "  |  \n" +
                                        "  3:OlapScanNode\n" +
                                        "     TABLE: m3\n" +
                                        "     PREAGGREGATION: ON\n" +
                                        "     PREDICATES: 21: v1 > 2\n" +
                                        "     partitions=2/3",
                                "  4:Project\n" +
                                        "  |  <slot 19> : 19: k1\n" +
                                        "  |  <slot 21> : 21: v1\n" +
                                        "  |  <slot 22> : 22: v2\n" +
                                        "  |  <slot 25> : CAST(20: k2 AS VARCHAR(65533))\n" +
                                        "  |  <slot 26> : CAST(23: v3 AS CHAR(20))\n" +
                                        "  |  <slot 27> : CAST(24: v4 AS VARCHAR(20))\n" +
                                        "  |  \n" +
                                        "  3:OlapScanNode\n" +
                                        "     TABLE: m3\n" +
                                        "     PREAGGREGATION: ON\n" +
                                        "     PREDICATES: 21: v1 > 2\n" +
                                        "     partitions=2/3"
                        };
                        int len = sqls.length;
                        for (int i = 0; i < len; i++) {
                            String query = sqls[i];
                            String plan = getFragmentPlan(query);
                            PlanTestBase.assertContains(plan, ":UNION");
                            PlanTestBase.assertContains(plan, "mv0");
                            PlanTestBase.assertContains(plan, expects[i]);
                        }
                    });
        });
    }

    @Test
    public void testTransparentRewriteWithCharTypeWithUnionRewrite() {
        starRocksAssert.withTable(m3, () -> {
            cluster.runSql("test", "insert into m3 values (1,1,1,1,1,2), (4,2,1,1,1,1), (10,10,10,10,10,10);");
            starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv0 " +
                            " PARTITION BY (k1) " +
                            " DISTRIBUTED BY HASH(k1) " +
                            " REFRESH DEFERRED MANUAL " +
                            " PROPERTIES (\n" +
                            " 'transparent_mv_rewrite_mode' = 'false'" +
                            " ) " +
                            " AS select * from m3 where v1 > 2;",
                    () -> {
                        starRocksAssert.refreshMvPartition(String.format("REFRESH MATERIALIZED VIEW mv0 \n" +
                                "PARTITION START ('%s') END ('%s')", "1", "3"));
                        MaterializedView mv1 = getMv("test", "mv0");
                        Set<String> mvNames = mv1.getPartitionNames();
                        Assertions.assertEquals("[p1]", mvNames.toString());
                        String[] sqls = {
                                "SELECT * from m3",
                                "SELECT * from m3 where v1 > 1",
                        };
                        String[] expects = {
                                "  7:Project\n" +
                                        "  |  <slot 19> : 19: k1\n" +
                                        "  |  <slot 21> : 21: v1\n" +
                                        "  |  <slot 22> : 22: v2\n" +
                                        "  |  <slot 25> : CAST(20: k2 AS VARCHAR(65533))\n" +
                                        "  |  <slot 26> : CAST(23: v3 AS CHAR(20))\n" +
                                        "  |  <slot 27> : CAST(24: v4 AS VARCHAR(20))\n" +
                                        "  |  \n" +
                                        "  6:OlapScanNode\n" +
                                        "     TABLE: m3\n" +
                                        "     PREAGGREGATION: ON\n" +
                                        "     PREDICATES: 21: v1 > 2\n" +
                                        "     partitions=2/3",
                                "  7:Project\n" +
                                        "  |  <slot 19> : 19: k1\n" +
                                        "  |  <slot 21> : 21: v1\n" +
                                        "  |  <slot 22> : 22: v2\n" +
                                        "  |  <slot 25> : CAST(20: k2 AS VARCHAR(65533))\n" +
                                        "  |  <slot 26> : CAST(23: v3 AS CHAR(20))\n" +
                                        "  |  <slot 27> : CAST(24: v4 AS VARCHAR(20))\n" +
                                        "  |  \n" +
                                        "  6:OlapScanNode\n" +
                                        "     TABLE: m3\n" +
                                        "     PREAGGREGATION: ON\n" +
                                        "     PREDICATES: 21: v1 > 2\n" +
                                        "     partitions=2/3"
                        };
                        int len = sqls.length;
                        for (int i = 0; i < len; i++) {
                            String query = sqls[i];
                            String plan = getFragmentPlan(query);
                            PlanTestBase.assertContains(plan, ":UNION");
                            PlanTestBase.assertContains(plan, "mv0");
                            PlanTestBase.assertContains(plan, expects[i]);
                        }
                    });
        });
    }

    @Test
    public void testTransparentRewriteWithPartitionPrune1() {
        starRocksAssert.withTable(m3, () -> {
            cluster.runSql("test", "insert into m3 values (1,1,1,1,1,2), (4,2,1,1,1,1), (10,10,10,10,10,10);");
            starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv0 " +
                            " PARTITION BY (k1) " +
                            " DISTRIBUTED BY HASH(k1) " +
                            " REFRESH DEFERRED MANUAL " +
                            " PROPERTIES (\n" +
                            " 'transparent_mv_rewrite_mode' = 'true'" +
                            " ) " +
                            " AS select * from m3;",
                    () -> {
                        starRocksAssert.refreshMvPartition(String.format("REFRESH MATERIALIZED VIEW mv0 \n" +
                                "PARTITION START ('%s') END ('%s')", "1", "3"));
                        MaterializedView mv1 = getMv("test", "mv0");
                        Set<String> mvNames = mv1.getPartitionNames();
                        Assertions.assertEquals("[p1]", mvNames.toString());
                        String[] sqls = {
                                "SELECT * from mv0 where k1=1",
                        };
                        String[] expects = {
                                "  4:Project\n" +
                                        "  |  <slot 19> : 19: k1\n" +
                                        "  |  <slot 21> : 21: v1\n" +
                                        "  |  <slot 22> : 22: v2\n" +
                                        "  |  <slot 25> : CAST(20: k2 AS VARCHAR(65533))\n" +
                                        "  |  <slot 26> : CAST(23: v3 AS CHAR(20))\n" +
                                        "  |  <slot 27> : CAST(24: v4 AS VARCHAR(20))\n" +
                                        "  |  \n" +
                                        "  3:OlapScanNode\n" +
                                        "     TABLE: m3\n" +
                                        "     PREAGGREGATION: ON\n" +
                                        "     PREDICATES: 19: k1 = 1\n" +
                                        "     partitions=0/3"
                        };
                        int len = sqls.length;
                        for (int i = 0; i < len; i++) {
                            String query = sqls[i];
                            String plan = getFragmentPlan(query);
                            PlanTestBase.assertContains(plan, ":UNION");
                            PlanTestBase.assertContains(plan, "mv0");
                            PlanTestBase.assertContains(plan, expects[i]);
                        }
                    });
        });
    }

    @Test
    public void testTransparentMVWithListPartitions1() {
        starRocksAssert.withTable(t1, () -> {
            String insertSql = "insert into t1 values(1, 1, '2021-12-01', 'beijing'), (1, 1, '2021-12-01', 'guangdong');";
            cluster.runSql("test", insertSql);
            starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv0 " +
                            " PARTITION BY (province) " +
                            " DISTRIBUTED BY HASH(province) " +
                            " REFRESH DEFERRED MANUAL " +
                            " PROPERTIES (\n" +
                            " 'transparent_mv_rewrite_mode' = 'true'" +
                            " ) " +
                            " AS select * from t1;",
                    () -> {
                        {
                            String plan = getFragmentPlan("select * from mv0");
                            PlanTestBase.assertContains(plan, "UNION", "mv0", "t1");
                        }
                        cluster.runSql("test", String.format("REFRESH MATERIALIZED VIEW mv0 PARTITION ('%s') with sync mode",
                                "beijing"));
                        MaterializedView mv1 = getMv("test", "mv0");
                        Set<String> mvNames = mv1.getPartitionNames();
                        Assertions.assertEquals("[p1, p2]", mvNames.toString());
                        // transparent mv
                        {
                            String plan = getFragmentPlan("select * from mv0");
                            PlanTestBase.assertContains(plan, "UNION", "mv0", "t1");
                        }
                    });
        });
    }

    @Test
    public void testTransparentMVWithListPartitions2() {
        starRocksAssert.withTable(t3, () -> {
            String insertSql = "insert into t3 values(1, 1, '2024-01-01', 'beijing')," +
                    "(1, 1, '2022-01-01', 'hangzhou');";
            cluster.runSql("test", insertSql);
            starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv0 " +
                            " PARTITION BY (province, dt) " +
                            " DISTRIBUTED BY HASH(province) " +
                            " REFRESH DEFERRED MANUAL " +
                            " PROPERTIES (\n" +
                            " 'transparent_mv_rewrite_mode' = 'true'" +
                            " ) " +
                            " AS select * from t3;",
                    () -> {
                        {
                            String plan = getFragmentPlan("select * from mv0");
                            PlanTestBase.assertContains(plan, "UNION", "mv0", "t3");
                        }
                        cluster.runSql("test", String.format("REFRESH MATERIALIZED VIEW mv0 PARTITION (('%s', '%s')) " +
                                        "with sync mode", "beijing", "2024-01-01"));
                        MaterializedView mv1 = getMv("test", "mv0");
                        Set<String> mvNames = mv1.getPartitionNames();
                        Assertions.assertEquals("[p1, p2, p3, p4]", mvNames.toString());
                        // transparent mv
                        {
                            String plan = getFragmentPlan("select * from mv0");
                            PlanTestBase.assertContains(plan, "UNION", "mv0", "t3");
                        }
                    });
        });
    }

    @Test
    public void testTransparentMVWithListPartitionsPartialColumns1() {
        starRocksAssert.withTable(t3, () -> {
            String insertSql = "insert into t3 values(1, 1, '2024-01-01', 'beijing')," +
                    "(1, 1, '2022-01-01', 'hangzhou');";
            cluster.runSql("test", insertSql);
            starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv0 " +
                            " PARTITION BY (province, dt) " +
                            " DISTRIBUTED BY HASH(province) " +
                            " REFRESH DEFERRED MANUAL " +
                            " AS select * from t3;",
                    () -> {
                        cluster.runSql("test", String.format("REFRESH MATERIALIZED VIEW mv0 PARTITION (('%s', '%s')) " +
                                "with sync mode", "beijing", "2024-01-01"));
                        MaterializedView mv1 = getMv("test", "mv0");
                        Set<String> mvNames = mv1.getPartitionNames();
                        Assertions.assertEquals("[p1, p2, p3, p4]", mvNames.toString());
                        // transparent mv
                        {
                            String plan = getFragmentPlan("select dt from t3", TExplainLevel.COSTS, "");
                            PlanTestBase.assertContains(plan, "UNION", "mv0", "t3");
                            PlanTestBase.assertContains(plan, "|  output exprs:\n" +
                                    "  |      [7, VARCHAR(1048576), false]\n" +
                                    "  |  child exprs:\n" +
                                    "  |      [11: dt, VARCHAR, false]\n" +
                                    "  |      [17: cast, VARCHAR(10), false]");
                        }
                    });
        });
    }

    @Test
    public void testTransparentMVWithListPartitionsPartialColumns2() {
        starRocksAssert.withTable(t3, () -> {
            String insertSql = "insert into t3 values(1, 1, '2024-01-01', 'beijing')," +
                    "(1, 1, '2022-01-01', 'hangzhou');";
            cluster.runSql("test", insertSql);
            starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv0 " +
                            " PARTITION BY (province, dt) " +
                            " REFRESH DEFERRED MANUAL " +
                            " AS select province, dt, min(age) from t3 group by province, dt;",
                    () -> {
                        cluster.runSql("test", String.format("REFRESH MATERIALIZED VIEW mv0 PARTITION (('%s', '%s')) " +
                                "with sync mode", "beijing", "2024-01-01"));
                        MaterializedView mv1 = getMv("test", "mv0");
                        Set<String> mvNames = mv1.getPartitionNames();
                        Assertions.assertEquals("[p1, p2, p3, p4]", mvNames.toString());
                        // transparent mv
                        {
                            String plan = getFragmentPlan("select min(age) from t3 group by province;", TExplainLevel.COSTS, "");
                            PlanTestBase.assertContains(plan, "UNION", "mv0", "t3");
                            PlanTestBase.assertContains(plan, "  0:UNION\n" +
                                    "  |  output exprs:\n" +
                                    "  |      [6, VARCHAR(1048576), false] | [8, SMALLINT, true]\n" +
                                    "  |  child exprs:\n" +
                                    "  |      [9: province, VARCHAR, false] | [11: min(age), SMALLINT, true]\n" +
                                    "  |      [17: cast, VARCHAR(64), false] | [16: min, SMALLINT, true]");
                        }
                    });
        });
    }

    @Test
    public void testTransparentRewriteWithAggregateColumnsPrune() {
        starRocksAssert.withTable(m1, () -> {
            cluster.runSql("test", "insert into m1 values (1,1,1,1,1), (4,2,1,1,1);");
            starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv0 " +
                            " PARTITION BY (k1) " +
                            " DISTRIBUTED BY HASH(k1) " +
                            " REFRESH DEFERRED MANUAL " +
                            " PROPERTIES (\n" +
                            " 'transparent_mv_rewrite_mode' = 'true'" +
                            " ) " +
                            " AS SELECT k1, k2, sum(v1) as agg1 from m1 group by k1, k2;",
                    () -> {
                        starRocksAssert.refreshMvPartition(String.format("REFRESH MATERIALIZED VIEW mv0 \n" +
                                "PARTITION START ('%s') END ('%s')", "1", "3"));
                        MaterializedView mv1 = getMv("test", "mv0");
                        Set<String> mvNames = mv1.getPartitionNames();
                        Assertions.assertEquals("[p1]", mvNames.toString());

                        {
                            String query = "SELECT k1, agg1 from mv0 where k1=1";
                            String plan = getFragmentPlan(query, TExplainLevel.VERBOSE);
                            PlanTestBase.assertContains(plan, "  0:UNION\n" +
                                    "  |  output exprs:\n" +
                                    "  |      [1, INT, true] | [3, BIGINT, true]\n" +
                                    "  |  child exprs:\n" +
                                    "  |      [7: k1, INT, true] | [9: agg1, BIGINT, true]\n" +
                                    "  |      [10: k1, INT, true] | [15: sum, BIGINT, true]");
                            PlanTestBase.assertContains(plan, "mv0");
                            PlanTestBase.assertContains(plan, "  4:AGGREGATE (update finalize)\n" +
                                    "  |  aggregate: sum[([12: v1, INT, true]); args: INT; result: BIGINT; " +
                                    "args nullable: true; result nullable: true]\n" +
                                    "  |  group by: [10: k1, INT, true], [11: k2, VARCHAR, true]");
                        }

                        {
                            String query = "SELECT k1, sum(v1) as agg1 from m1 group by k1;";
                            String plan = getFragmentPlan(query, TExplainLevel.VERBOSE);
                            PlanTestBase.assertContains(plan, "  0:UNION\n" +
                                    "  |  output exprs:\n" +
                                    "  |      [7, INT, true] | [9, BIGINT, true]\n" +
                                    "  |  child exprs:\n" +
                                    "  |      [10: k1, INT, true] | [12: agg1, BIGINT, true]\n" +
                                    "  |      [13: k1, INT, true] | [18: sum, BIGINT, true]");
                            PlanTestBase.assertContains(plan, "mv0");
                            PlanTestBase.assertContains(plan, "4:AGGREGATE (update serialize)\n" +
                                    "  |  STREAMING\n" +
                                    "  |  aggregate: sum[([15: v1, INT, true]); args: INT; result: BIGINT; " +
                                    "args nullable: true; result nullable: true]\n" +
                                    "  |  group by: [13: k1, INT, true]");
                        }
                    });
        });
    }

    @Test
    public void testCompensationKeepsGroupingKeysWithoutRollup() {
        MTable intTable = new MTable("m_int", "k1",
                ImmutableList.of("k1 INT", "k2 INT", "v1 INT"),
                "k1",
                ImmutableList.of(
                        "PARTITION `p1` VALUES LESS THAN ('3')",
                        "PARTITION `p2` VALUES LESS THAN ('6')",
                        "PARTITION `p3` VALUES LESS THAN ('9')"
                )
        );
        starRocksAssert.withTable(intTable, () -> {
            cluster.runSql("test", "insert into m_int values (1,1,1), (4,1,1), (4,2,1);");
            starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv0 " +
                            " PARTITION BY (k1) " +
                            " DISTRIBUTED BY HASH(k1) " +
                            " REFRESH DEFERRED MANUAL " +
                            " AS SELECT k1, k2, sum(v1) as agg1, count(*) as cnt from m_int group by k1, k2;",
                    () -> {
                        starRocksAssert.refreshMvPartition(String.format("REFRESH MATERIALIZED VIEW mv0 \n" +
                                "PARTITION START ('%s') END ('%s')", "1", "3"));
                        MaterializedView mv1 = getMv("test", "mv0");
                        Assertions.assertEquals("[p1]", mv1.getPartitionNames().toString());

                        String[] mvGrainQueries = {
                                "SELECT /*+ SET_VAR(enable_materialized_view_text_match_rewrite = false) */ " +
                                        "count(*), avg(agg1) FROM " +
                                        "(SELECT k1, k2, sum(v1) as agg1, count(*) as cnt from m_int group by k1, k2) t",
                                "SELECT /*+ SET_VAR(enable_materialized_view_text_match_rewrite = false) */ " +
                                        "count(*) FROM " +
                                        "(SELECT k1, k2, sum(v1) as agg1, count(*) as cnt from m_int group by k1, k2) t",
                        };
                        for (String query : mvGrainQueries) {
                            String plan = getFragmentPlan(query);
                            PlanTestBase.assertContains(plan, "UNION", "mv0", "m_int");
                            PlanTestBase.assertMatches(plan, "group by: \\d+: k1, \\d+: k2");
                        }

                        String rollupQuery = "SELECT k1, sum(v1) from m_int group by k1";
                        String plan = getFragmentPlan(rollupQuery);
                        PlanTestBase.assertContains(plan, "UNION", "mv0", "m_int");
                        PlanTestBase.assertNotMatches(plan, "group by: \\d+: k1, \\d+: k2");
                    });
        });
    }

    @Test
    public void testTransparentRewriteWithAggregateFilterColumnsPrune() {
        starRocksAssert.withTable(m1, () -> {
            cluster.runSql("test", "insert into m1 values (1,1,1,1,1), (4,2,1,1,1);");
            starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv0 " +
                            " PARTITION BY (k1) " +
                            " DISTRIBUTED BY HASH(k1) " +
                            " REFRESH DEFERRED MANUAL " +
                            " PROPERTIES (\n" +
                            " 'transparent_mv_rewrite_mode' = 'true'" +
                            " ) " +
                            " AS SELECT k1, k2, sum(v1) as agg1 from m1 group by k1, k2;",
                    () -> {
                        starRocksAssert.refreshMvPartition(String.format("REFRESH MATERIALIZED VIEW mv0 \n" +
                                "PARTITION START ('%s') END ('%s')", "1", "3"));
                        MaterializedView mv1 = getMv("test", "mv0");
                        Set<String> mvNames = mv1.getPartitionNames();
                        Assertions.assertEquals("[p1]", mvNames.toString());
                        {
                            String query = "SELECT k1, sum(v1) as agg1 from m1 group by k1 having sum(v1) > 2;";
                            String plan = getFragmentPlan(query, TExplainLevel.VERBOSE);
                            PlanTestBase.assertContains(plan, "  0:UNION\n" +
                                    "  |  output exprs:\n" +
                                    "  |      [7, INT, true] | [9, BIGINT, true]\n" +
                                    "  |  child exprs:\n" +
                                    "  |      [10: k1, INT, true] | [12: agg1, BIGINT, true]\n" +
                                    "  |      [13: k1, INT, true] | [18: sum, BIGINT, true]");
                            PlanTestBase.assertContains(plan, "mv0");
                            PlanTestBase.assertContains(plan, "4:AGGREGATE (update serialize)\n" +
                                    "  |  STREAMING\n" +
                                    "  |  aggregate: sum[([15: v1, INT, true]); args: INT; result: BIGINT; " +
                                    "args nullable: true; result nullable: true]\n" +
                                    "  |  group by: [13: k1, INT, true]");
                        }

                        {
                            String query = "SELECT k1, sum(v1) as agg1 from m1 group by k1 having sum(v1) > 0;";
                            String plan = getFragmentPlan(query, TExplainLevel.VERBOSE);
                            PlanTestBase.assertContains(plan, "  0:UNION\n" +
                                    "  |  output exprs:\n" +
                                    "  |      [7, INT, true] | [9, BIGINT, true]\n" +
                                    "  |  child exprs:\n" +
                                    "  |      [10: k1, INT, true] | [12: agg1, BIGINT, true]\n" +
                                    "  |      [13: k1, INT, true] | [18: sum, BIGINT, true]");
                            PlanTestBase.assertContains(plan, "mv0");
                            PlanTestBase.assertContains(plan, "4:AGGREGATE (update serialize)\n" +
                                    "  |  STREAMING\n" +
                                    "  |  aggregate: sum[([15: v1, INT, true]); args: INT; result: BIGINT; " +
                                    "args nullable: true; result nullable: true]\n" +
                                    "  |  group by: [13: k1, INT, true]");
                        }
                    });
        });
    }

    @Test
    public void testTransparentRewriteWithJoinColumnsPrune() {
        starRocksAssert.withTable(m1, () -> {
            cluster.runSql("test", "insert into m1 values (1,1,1,1,1), (4,2,1,1,1);");
            starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv0 " +
                            " PARTITION BY (ak1) " +
                            " REFRESH DEFERRED MANUAL " +
                            " PROPERTIES (\n" +
                            " 'transparent_mv_rewrite_mode' = 'true'" +
                            " ) " +
                            " AS SELECT a.k1 as ak1, a.k2 as ak2, a.v1 as av1," +
                            "   b.k1 as bk1, b.k2 as bk2, b.v1 as bv1 " +
                            "   from m1 a join m1 b on a.k1=b.k1;",
                    () -> {
                        starRocksAssert.refreshMvPartition(String.format("REFRESH MATERIALIZED VIEW mv0 \n" +
                                "PARTITION START ('%s') END ('%s')", "1", "3"));
                        MaterializedView mv1 = getMv("test", "mv0");
                        Set<String> mvNames = mv1.getPartitionNames();
                        Assertions.assertEquals("[p1]", mvNames.toString());

                        {
                            String query = "SELECT a.k1, b.v1 from m1 a join m1 b on a.k1=b.k1;";
                            String plan = getFragmentPlan(query, TExplainLevel.VERBOSE);
                            PlanTestBase.assertContains(plan, "mv0");
                            PlanTestBase.assertContains(plan, "  0:UNION\n" +
                                    "  |  output exprs:\n" +
                                    "  |      [11, INT, true] | [16, INT, true]\n" +
                                    "  |  child exprs:\n" +
                                    "  |      [17: ak1, INT, true] | [22: bv1, INT, true]\n" +
                                    "  |      [23: k1, INT, true] | [30: v1, INT, true]");
                        }
                    });
        });
    }

    @Test
    public void testTransparentRewriteWithColumnsPrune() {
        final String ddl = "CREATE TABLE mock_tbl1 (\n" +
                "data_hour varchar(65533) NOT NULL,\n" +
                "event_min varchar(65533) NOT NULL,\n" +
                "mc_id int(11) NULL,\n" +
                "c_id int(11) NULL,\n" +
                "target_id int(11) NULL,\n" +
                "c_slot_id varchar(65533) NULL,\n" +
                "adx_slot_id int(11) NULL,\n" +
                "mc_slot_type int(11) NULL,\n" +
                "mc_slot_id varchar(65533) NULL,\n" +
                "c_slot_type int(11) NULL,\n" +
                "adx_c_slot_id int(11) NULL DEFAULT \"-1\",\n" +
                "conv_type_id varchar(65533) NULL,\n" +
                "sdkv varchar(65533) NULL,\n" +
                "pkg varchar(65533) NULL,\n" +
                "c_pkg varchar(65533) NULL,\n" +
                "platform varchar(65533) NULL,\n" +
                "integrate_by int(11) NULL,\n" +
                "flow_price double NULL DEFAULT \"0.2894\",\n" +
                "mc_category int(11) NULL,\n" +
                "mc_tier int(11) NULL,\n" +
                "version varchar(65533) NULL,\n" +
                "c_task_id varchar(65533) NULL,\n" +
                "p_id int(11) NULL DEFAULT \"-1\",\n" +
                "experiment_id varchar(65533) NULL,\n" +
                "touch_amount varchar(65533) NULL,\n" +
                "s_req bigint(20) NULL,\n" +
                "c_req bigint(20) NULL,\n" +
                "s_win bigint(20) NULL,\n" +
                "c_win bigint(20) NULL,\n" +
                "imp bigint(20) NULL,\n" +
                "clk bigint(20) NULL,\n" +
                "c_floor double NULL,\n" +
                "c_fill_price double NULL,\n" +
                "c_fee_price double NULL DEFAULT \"0\",\n" +
                "imp_c_bid_price double NULL DEFAULT \"0\",\n" +
                "c_req_timeout bigint(20) NULL,\n" +
                "s_bid_price double NULL,\n" +
                "s_floor double NULL,\n" +
                "c_win_price double NULL,\n" +
                "c_fill_req bigint(20) NULL,\n" +
                "c_fill_valid bigint(20) NULL DEFAULT \"0\",\n" +
                "used_time bigint(20) NULL,\n" +
                "c_used_time bigint(20) NULL DEFAULT \"0\",\n" +
                "cr double NULL,\n" +
                "cr_rebate double NULL,\n" +
                "mc_cr double NULL,\n" +
                "body_size bigint(20) NULL,\n" +
                "launch bigint(20) NULL,\n" +
                "mc_origin_cr double NULL DEFAULT \"0\",\n" +
                "data_date datetime NOT NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(data_hour, event_min, mc_id)\n" +
                "PARTITION BY date_trunc('hour', data_date)\n" +
                "DISTRIBUTED BY HASH(pkg, c_slot_id, mc_id) BUCKETS 6\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\"\n" +
                ");";
        starRocksAssert.withTable(ddl, () -> {
            cluster.runSql("test", "insert into mock_tbl1(data_hour, event_min, " +
                    "mc_id, data_date,pkg, c_slot_id ) values('2025-01-20 05:17:01', '1', '1', " +
                    "'2025-01-20 05:17:02', '1', '1');");
            starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW test_mv1\n" +
                            "PARTITION BY (data_date)\n" +
                            "REFRESH DEFERRED ON_CHANGE\n" +
                            "PROPERTIES (\n" +
                            "\"partition_refresh_number\" = \"1\",\n" +
                            "\"transparent_mv_rewrite_mode\" = \"true\"\n" +
                            ")\n" +
                            "AS SELECT date_trunc('day', data_date) AS data_date, to_date(data_date) AS dt, " +
                            "mc_id, c_id, target_id, mc_slot_type, mc_slot_id, c_slot_id, " +
                            "adx_slot_id, platform, sdkv, pkg, c_pkg, conv_type_id, c_slot_type, adx_c_slot_id, " +
                            "c_task_id, p_id, experiment_id, mc_tier, mc_category, " +
                            "integrate_by, version, sum(c_floor) AS c_floor, sum(imp) AS imp, " +
                            "sum(cr) AS cr, sum(c_fill_price) AS c_fill_price, " +
                            "sum(c_fee_price) AS c_fee_price, sum(imp_c_bid_price) AS imp_c_bid_price, " +
                            "sum(c_req_timeout) AS c_req_timeout, sum(s_bid_price) AS s_bid_price, " +
                            "sum(mc_cr) AS mc_cr, sum(clk) AS clk, sum(s_floor) AS s_floor, " +
                            "sum(c_win_price) AS c_win_price, sum(s_req) AS s_req, sum(launch) AS launch, " +
                            "sum(s_win) AS s_win, sum(c_fill_req) AS c_fill_req, " +
                            "sum(c_req) AS c_req, sum(used_time) AS used_time, " +
                            "sum(c_used_time) AS c_used_time, sum(c_win) AS c_win, " +
                            "sum(body_size) AS body_size, sum(cr_rebate) AS cr_rebate, " +
                            "sum(mc_origin_cr) AS mc_origin_cr\n" +
                            "FROM mock_tbl1\n" +
                            "WHERE data_date >= '2024-10-11 00:00:00'\n" +
                            "GROUP BY date_trunc('day', data_date), to_date(data_date), " +
                            "mc_id, c_id, target_id, mc_slot_type, mc_slot_id, " +
                            "c_slot_id, adx_slot_id, platform, sdkv, pkg, c_pkg, conv_type_id, " +
                            "c_slot_type, adx_c_slot_id, c_task_id, p_id, " +
                            "experiment_id, mc_tier, mc_category, integrate_by, version;",
                    () -> {
                        starRocksAssert.refreshMV(connectContext, "test_mv1");

                        MaterializedView mv1 = getMv("test", "test_mv1");
                        Assertions.assertTrue(mv1 != null);

                        cluster.runSql("test", "insert into mock_tbl1(data_hour, event_min, mc_id, data_date,pkg, " +
                                "c_slot_id ) values('2025-01-21 05:17:01', '1', '1', '2025-01-21 05:17:02', '1', '1');\n");
                        {
                            String query = "select date_trunc('day', data_date) \n" +
                                    "from mock_tbl1\n" +
                                    "group by date_trunc('day', data_date)";
                            String plan = getFragmentPlan(query, TExplainLevel.VERBOSE);
                            PlanTestBase.assertContains(plan, "test_mv1");
                            PlanTestBase.assertContains(plan, " 0:UNION\n" +
                                    "  |  output exprs:\n" +
                                    "  |      [150, DATETIME, true]\n" +
                                    "  |  child exprs:\n" +
                                    "  |      [148: date_trunc, DATETIME, true]\n" +
                                    "  |      [149: date_trunc, DATETIME, true");
                            PlanTestBase.assertContains(plan, "2:Project\n" +
                                    "  |  output columns:\n" +
                                    "  |  148 <-> date_trunc[('day', [98: data_date, DATETIME, false]); " +
                                    "args: VARCHAR,DATETIME; result: DATETIME; args nullable: false; result nullable: true]");
                        }
                    });
        });
    }

    @Test
    public void testTransparentRewriteWithOrderBy() {
        starRocksAssert.withTable(m1, () -> {
            cluster.runSql("test", "insert into m1 values (1,1,1,1,1), (4,2,1,1,1);");
            starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv0 " +
                            " PARTITION BY (k1) " +
                            " DISTRIBUTED BY HASH(k1) " +
                            " ORDER BY (v11, k2, k1) " +
                            " REFRESH DEFERRED MANUAL " +
                            " PROPERTIES (\n" +
                            " 'transparent_mv_rewrite_mode' = 'true'" +
                            " ) " +
                            " AS SELECT k1, k2, sum(v1) as v11 from m1 group by k1, k2;",
                    () -> {
                        starRocksAssert.refreshMvPartition(String.format("REFRESH MATERIALIZED VIEW mv0 \n" +
                                "PARTITION START ('%s') END ('%s')", "1", "3"));
                        MaterializedView mv1 = getMv("test", "mv0");
                        Set<String> mvNames = mv1.getPartitionNames();
                        Assertions.assertEquals("[p1]", mvNames.toString());
                        // test: query rewrite
                        {
                            final String query = "SELECT k1, k2, sum(v1) as v11 from m1 group by k1, k2;";
                            final String plan = getFragmentPlan(query);
                            PlanTestBase.assertContains(plan, ":UNION");
                            PlanTestBase.assertContains(plan, "mv0");
                        }

                        // test: query mv directly
                        {
                            final String query = "SELECT k1, k2, v11 from mv0 where k1=1";
                            final String plan = getFragmentPlan(query);
                            PlanTestBase.assertContains(plan, ":UNION");
                            PlanTestBase.assertContains(plan, "mv0");
                            PlanTestBase.assertContains(plan, " OUTPUT EXPRS:3: k1 | 2: k2 | 1: v11\n" +
                                    "  PARTITION: RANDOM");
                        }

                        // test: query mv directly
                        {
                            final String query = "SELECT k2, v11, k2 from mv0 where k1=1";
                            final String plan = getFragmentPlan(query);
                            PlanTestBase.assertContains(plan, ":UNION");
                            PlanTestBase.assertContains(plan, "mv0");
                            PlanTestBase.assertContains(plan, "OUTPUT EXPRS:2: k2 | 1: v11 | 2: k2");
                        }

                        // test: query mv directly
                        {
                            final String query = "SELECT * from mv0 where k1=1";
                            final String plan = getFragmentPlan(query);
                            PlanTestBase.assertContains(plan, ":UNION");
                            PlanTestBase.assertContains(plan, "mv0");
                            PlanTestBase.assertContains(plan, " OUTPUT EXPRS:1: v11 | 2: k2 | 3: k1");
                        }
                    });
        });
    }

    @Test
    public void testTransparentRewriteWithNonDeterministicFunctions() {
        starRocksAssert.withTable(R2, (obj) -> {
            String tableName = (String) obj;
            withTablePartitionsV2(tableName);
            OlapTable olapTable = (OlapTable) starRocksAssert.getTable("test", tableName);
            Assertions.assertEquals(4, olapTable.getVisiblePartitions().size());
            cluster.runSql("test", String.format("insert into %s values ('2024-02-01', 1, 1);", tableName));

            starRocksAssert.withMaterializedView(String.format("CREATE MATERIALIZED VIEW mv0 " +
                            " PARTITION BY (dt) " +
                            " REFRESH DEFERRED MANUAL " +
                            " PROPERTIES (\n" +
                            " 'transparent_mv_rewrite_mode' = 'true'" +
                            " ) " +
                            " AS SELECT dt, k2, sum(v1) as agg1 from %s where date_trunc('day', dt) < timestamp(curdate()) " +
                            " group by dt, k2;", tableName),
                    () -> {
                        starRocksAssert.refreshMvPartition(String.format("REFRESH MATERIALIZED VIEW mv0 \n"));
                        MaterializedView mv = getMv("test", "mv0");
                        Set<String> mvNames = mv.getPartitionNames();
                        Assertions.assertEquals(4, mvNames.size());

                        // test mv get plan context
                        {
                            MvPlanContext mvPlanContext = getOptimizedPlan(mv, true, true);
                            Assertions.assertTrue(mvPlanContext != null);
                            Assertions.assertTrue(!mvPlanContext.isValidMvPlan());
                            Assertions.assertTrue(mvPlanContext.getLogicalPlan() == null);
                            Assertions.assertTrue(mvPlanContext.getInvalidReason().contains("non-deterministic function"));
                        }
                        {
                            MvPlanContext mvPlanContext = getOptimizedPlan(mv, true, false);
                            Assertions.assertTrue(mvPlanContext != null);
                            Assertions.assertFalse(mvPlanContext.isValidMvPlan());
                            Assertions.assertTrue(mvPlanContext.getLogicalPlan() != null);
                            // For transparent mv we cannot const fold non-deterministic function because it should be changed
                            // for each time.
                            Assertions.assertTrue(hasNonDeterministicFunction(mvPlanContext.getLogicalPlan()));
                        }

                        {
                            String query = "SELECT * from mv0;";
                            String plan = getFragmentPlan(query);
                            PlanTestBase.assertContains(plan, "mv0");
                            PlanTestBase.assertNotContains(plan, tableName);
                        }

                        {
                            // add new partitions
                            LocalDateTime now = LocalDateTime.now();
                            addRangePartition(tableName, "p5",
                                    now.plusDays(1).format(DateTimeFormatter.ofPattern("yyyy-MM-dd")),
                                    now.plusDays(2).format(DateTimeFormatter.ofPattern("yyyy-MM-dd")),
                                    true);
                            String query = "SELECT * from mv0;";
                            FeConstants.enablePruneEmptyOutputScan = true;
                            String plan = getFragmentPlan(query);
                            FeConstants.enablePruneEmptyOutputScan = false;
                            PlanTestBase.assertContains(plan, "mv0");
                            PlanTestBase.assertNotContains(plan, "UNION", tableName);
                        }
                        {
                            // add new partitions
                            LocalDateTime now = LocalDateTime.now();
                            addRangePartition(tableName, "p6",
                                    now.minusDays(2).format(DateTimeFormatter.ofPattern("yyyy-MM-dd")),
                                    now.minusDays(1).format(DateTimeFormatter.ofPattern("yyyy-MM-dd")),
                                    true);
                            String query = "SELECT * from mv0;";
                            String plan = getFragmentPlan(query);
                            PlanTestBase.assertContains(plan, "mv0");
                            PlanTestBase.assertContains(plan, "UNION", tableName);
                        }
                    });
        });
    }

    private static final String DAY_PARTITIONS = "PARTITION BY RANGE(dt)(" +
            "PARTITION p1 VALUES [('2024-01-01'),('2024-01-02')), " +
            "PARTITION p2 VALUES [('2024-01-02'),('2024-01-03'))) ";

    private void withDayTables(StarRocksAssert.ExceptionRunnable runner) {
        String props = " DISTRIBUTED BY HASH(dt) BUCKETS 1 PROPERTIES('replication_num'='1')";
        starRocksAssert.withTable("CREATE TABLE day_a(dt date, v int) " + DAY_PARTITIONS + props, () ->
                starRocksAssert.withTable("CREATE TABLE day_b(dt date, v int) PARTITION BY RANGE(dt)(" +
                        "PARTITION p1 VALUES [('2024-01-01'),('2024-01-02')))" + props, () ->
                        starRocksAssert.withTable("CREATE TABLE no_part(dt date, v int)" + props, () -> {
                            cluster.runSql("test", "insert into day_a partition(p1) values ('2024-01-01', 1)");
                            cluster.runSql("test", "insert into day_b values ('2024-01-01', 1)");
                            cluster.runSql("test", "insert into no_part values ('2024-01-01', 1)");
                            runner.run();
                        })));
    }

    private void withDayMv(String query, StarRocksAssert.ExceptionRunnable runner) {
        String ddl = "CREATE MATERIALIZED VIEW day_mv PARTITION BY (dt) " +
                " DISTRIBUTED BY HASH(dt) REFRESH DEFERRED MANUAL " +
                " PROPERTIES ('replication_num' = '1', 'transparent_mv_rewrite_mode' = 'true') AS " + query;
        starRocksAssert.withMaterializedView(ddl, () -> {
            starRocksAssert.refreshMV("REFRESH MATERIALIZED VIEW day_mv with sync mode");
            boolean textMatch = connectContext.getSessionVariable().isEnableMaterializedViewTextMatchRewrite();
            connectContext.getSessionVariable().setEnableMaterializedViewTextMatchRewrite(true);
            try {
                runner.run();
            } finally {
                connectContext.getSessionVariable().setEnableMaterializedViewTextMatchRewrite(textMatch);
            }
        });
    }

    @Test
    public void testUnionBranchWithoutStalePartitionsIsNotReadAgain() {
        withDayTables(() -> withDayMv("SELECT dt, v FROM day_a UNION ALL SELECT dt, v FROM day_b", () -> {
            // only day_a has a partition behind the stale mv partition
            cluster.runSql("test", "insert into day_a partition(p2) values ('2024-01-02', 2)");
            for (String query : List.of("SELECT * FROM day_mv",
                    "SELECT dt, v FROM day_a UNION ALL SELECT dt, v FROM day_b")) {
                String plan = getFragmentPlan(query);
                PlanTestBase.assertContains(plan, ": day_mv", ": day_a");
                PlanTestBase.assertNotContains(plan, ": day_b");
            }
        }));
    }

    @Test
    public void testUnionBranchWithoutRefBaseTableIsNotCompensated() {
        withDayTables(() -> withDayMv("SELECT dt, v FROM day_a UNION ALL SELECT dt, v FROM no_part", () -> {
            cluster.runSql("test", "insert into day_a partition(p2) values ('2024-01-02', 2)");
            for (String query : List.of("SELECT * FROM day_mv",
                    "SELECT dt, v FROM day_a UNION ALL SELECT dt, v FROM no_part")) {
                String plan = getFragmentPlan(query);
                PlanTestBase.assertContains(plan, ": day_a", ": no_part");
                PlanTestBase.assertNotContains(plan, ": day_mv");
            }
        }));
    }

    @Test
    public void testJoinWithNonRefBaseTableIsStillCompensated() {
        withDayTables(() -> withDayMv("SELECT a.dt, a.v, b.v AS w FROM day_a a JOIN no_part b ON a.v = b.v", () -> {
            cluster.runSql("test", "insert into day_a partition(p2) values ('2024-01-02', 2)");
            String plan = getFragmentPlan("SELECT * FROM day_mv");
            PlanTestBase.assertContains(plan, ": day_mv", ": day_a", ": no_part");
        }));
    }

    @Test
    public void testDroppedBasePartitionIsNotReturned() {
        withDayTables(() -> {
            cluster.runSql("test", "insert into day_a partition(p2) values ('2024-01-02', 2)");
            withDayMv("SELECT dt, sum(v) AS s FROM day_a GROUP BY dt", () -> {
                PlanTestBase.assertContains(getFragmentPlan("SELECT * FROM day_mv"), "partitions=2/2");
                starRocksAssert.alterTable("ALTER TABLE day_a DROP PARTITION p1 FORCE");
                String plan = getFragmentPlan("SELECT s + 1 FROM day_mv WHERE s > 0");
                PlanTestBase.assertContains(plan, ": day_mv", "partitions=1/2");
                PlanTestBase.assertNotContains(plan, ": day_a");
            });
        });
    }

    // rewrites the defining query of the mv without text match or transparent rewrite, after a change of day_a
    private void checkRewriteAfterBaseChange(String query, String change, boolean isRewritten) {
        withDayTables(() -> {
            cluster.runSql("test", "insert into day_a partition(p2) values ('2024-01-02', 2)");
            String ddl = "CREATE MATERIALIZED VIEW day_mv PARTITION BY (dt) DISTRIBUTED BY HASH(dt) " +
                    "REFRESH DEFERRED MANUAL PROPERTIES ('replication_num' = '1') AS " + query;
            starRocksAssert.withMaterializedView(ddl, () -> {
                starRocksAssert.refreshMV("REFRESH MATERIALIZED VIEW day_mv with sync mode");
                boolean textMatch = connectContext.getSessionVariable().isEnableMaterializedViewTextMatchRewrite();
                connectContext.getSessionVariable().setEnableMaterializedViewTextMatchRewrite(false);
                try {
                    PlanTestBase.assertContains(getFragmentPlan(query), ": day_mv");
                    cluster.runSql("test", change);
                    String plan = getFragmentPlan(query);
                    Assertions.assertEquals(isRewritten, plan.contains(": day_mv"), change + "\n" + plan);
                } finally {
                    connectContext.getSessionVariable().setEnableMaterializedViewTextMatchRewrite(textMatch);
                }
            });
        });
    }

    @Test
    public void testNoRewriteAfterDropPartitionOfNullSuppliedTable() {
        // the rows of no_part that matched the dropped partition have a null dt now, which the mv does not hold
        checkRewriteAfterBaseChange("SELECT a.dt, c.v FROM no_part c LEFT JOIN day_a a ON a.dt = c.dt",
                "ALTER TABLE day_a DROP PARTITION p1 FORCE", false);
    }

    @Test
    public void testNoRewriteAfterTruncatePartitionOfNullSuppliedTable() {
        checkRewriteAfterBaseChange("SELECT a.dt, c.v FROM no_part c LEFT JOIN day_a a ON a.dt = c.dt",
                "TRUNCATE TABLE day_a PARTITION(p1)", false);
    }

    @Test
    public void testRewriteAfterDropPartitionOfPreservedTable() {
        checkRewriteAfterBaseChange("SELECT a.dt, a.v, c.v AS w FROM day_a a LEFT JOIN no_part c ON a.dt = c.dt",
                "ALTER TABLE day_a DROP PARTITION p1 FORCE", true);
    }

    @Test
    public void testOuterJoinWithoutStalePartitionsOnPreservedSideIsNotCompensated() {
        withDayTables(() -> withDayMv("SELECT b.dt, b.v, a.v AS w FROM day_b b LEFT JOIN day_a a ON a.dt = b.dt", () -> {
            // day_b has no partition behind the stale mv partition, so nothing would restrict it
            cluster.runSql("test", "insert into day_a partition(p2) values ('2024-01-02', 2)");
            String plan = getFragmentPlan("SELECT * FROM day_mv");
            PlanTestBase.assertContains(plan, ": day_a", ": day_b");
            PlanTestBase.assertNotContains(plan, ": day_mv");
        }));
    }

    @Test
    public void testTextMatchedTransparentMvIsCompensatedOnce() {
        withDayTables(() -> withDayMv("SELECT dt, v + 1 AS w FROM day_a", () -> {
            cluster.runSql("test", "insert into day_a partition(p2) values ('2024-01-02', 2)");
            String plan = getFragmentPlan("SELECT dt, v + 1 AS w FROM day_a");
            PlanTestBase.assertContains(plan, ": day_mv");
            Assertions.assertEquals(2, plan.split("TABLE: day_a", -1).length, plan);
        }));
    }

    @Test
    public void testDroppedBasePartitionWithRowsOfOtherTables() {
        for (String query : List.of("SELECT dt, v FROM day_a UNION ALL SELECT dt, v FROM no_part",
                "SELECT a.dt, c.v FROM no_part c LEFT JOIN day_a a ON a.dt = c.dt")) {
            withDayTables(() -> withDayMv(query, () -> {
                starRocksAssert.alterTable("ALTER TABLE day_a DROP PARTITION p1 FORCE");
                // the rows of no_part in the stale mv partition are still valid
                String plan = getFragmentPlan("SELECT * FROM day_mv");
                PlanTestBase.assertContains(plan, ": day_a", ": no_part");
                PlanTestBase.assertNotContains(plan, ": day_mv");
            }));
        }
    }

    @Test
    public void testUnionBranchWithRowsOutsideBasePartitionsIsNotSkipped() {
        // the unmatched rows of an outer join and the total of a rollup are in the null partition of the mv, whatever
        // partitions day_b has
        for (String branch : List.of("SELECT b.dt, c.v FROM no_part c LEFT JOIN day_b b ON c.dt = b.dt",
                "SELECT dt, sum(v) AS v FROM day_b GROUP BY ROLLUP(dt)")) {
            withDayTables(() -> withDayMv("SELECT dt, v FROM day_a UNION ALL " + branch, () -> {
                cluster.runSql("test", "insert into day_a partition(p2) values ('2024-01-02', 2)");
                String plan = getFragmentPlan("SELECT * FROM day_mv");
                PlanTestBase.assertContains(plan, ": day_a", ": day_b");
                PlanTestBase.assertNotContains(plan, ": day_mv");
            }));
        }
    }

    @Test
    public void testUnionBranchWithGroupByIsSkipped() {
        withDayTables(() -> withDayMv("SELECT dt, v FROM day_a UNION ALL " +
                "SELECT dt, sum(v) AS v FROM day_b WHERE v > 0 GROUP BY dt", () -> {
                    cluster.runSql("test", "insert into day_a partition(p2) values ('2024-01-02', 2)");
                    String plan = getFragmentPlan("SELECT * FROM day_mv");
                    PlanTestBase.assertContains(plan, ": day_mv", ": day_a");
                    PlanTestBase.assertNotContains(plan, ": day_b");
                }));
    }
}
