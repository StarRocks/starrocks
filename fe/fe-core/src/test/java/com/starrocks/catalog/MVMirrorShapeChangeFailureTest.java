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
import com.starrocks.common.DdlException;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.qe.ConnectContext;
import com.starrocks.scheduler.Constants;
import com.starrocks.scheduler.TaskRun;
import com.starrocks.scheduler.mv.pct.MVPCTRefreshProcessor;
import com.starrocks.scheduler.persist.MVTaskRunExtraMessage;
import com.starrocks.server.LocalMetastore;
import com.starrocks.sql.ast.AddPartitionClause;
import com.starrocks.sql.common.DmlException;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MVTestBase;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * A partition shape change drops populated partitions before the insert that fills their replacements commits.
 * The affected partitions' version entries and rewrite freshness must be invalidated <em>before</em> the first
 * drop (while untouched recent partitions keep their tracked versions), so a failure in the middle of the
 * synchronization cannot leave the mv claiming to be fresh over empty replacements, and recovery only rebuilds
 * the replaced month without forcing untouched daily partitions to re-refresh.
 */
public class MVMirrorShapeChangeFailureTest extends MVTestBase {

    private static final String MAY_RANGE = "PARTITION p202105 values [('2021-05-01'),('2021-06-01'))";
    private static final String JUNE_DAY1 = "PARTITION p20210601 values [('2021-06-01'),('2021-06-02'))";
    private static final String JUNE_DAY2 = "PARTITION p20210602 values [('2021-06-02'),('2021-06-03'))";
    private static final String COARSE_MAY = "p20210501_20210601";

    @BeforeAll
    public static void beforeClass() throws Exception {
        MVTestBase.beforeClass();
    }

    @Test
    public void testFailedShapeChangeInvalidatesOnlyReplacedPartitionsAndRecovers() throws Exception {
        AtomicBoolean failAdds = new AtomicBoolean(false);
        new MockUp<LocalMetastore>() {
            @Mock
            public void addPartitions(Invocation invocation, ConnectContext ctx, Database db, String tableName,
                                      AddPartitionClause clause) throws DdlException {
                if (failAdds.get()) {
                    throw new DdlException("injected partition creation failure");
                }
                invocation.proceed(ctx, db, tableName, clause);
            }
        };

        starRocksAssert.withTable("CREATE TABLE test.mirror_shape_fail_base\n" +
                "(k1 date, k2 int, v1 int)\n" +
                "PARTITION BY RANGE(k1)\n(" + MAY_RANGE + ", " + JUNE_DAY1 + ", " + JUNE_DAY2 + ")\n" +
                "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                "PROPERTIES('replication_num'='1');");
        executeInsertSql(connectContext,
                "insert into mirror_shape_fail_base partition(p202105) values('2021-05-06', 1, 1);");
        executeInsertSql(connectContext,
                "insert into mirror_shape_fail_base partition(p20210601) values('2021-06-01', 1, 2);");
        executeInsertSql(connectContext,
                "insert into mirror_shape_fail_base partition(p20210602) values('2021-06-02', 1, 3);");

        Table baseTable = getTable(DB_NAME, "mirror_shape_fail_base");

        starRocksAssert.withMaterializedView(
                "create materialized view test.mv_mirror_shape_fail\n" +
                        "partition by date_trunc('day', k1)\n" +
                        "distributed by hash(k2) buckets 3\n" +
                        "properties('replication_num'='1', 'partition_refresh_number'='-1')\n" +
                        "refresh deferred manual\n" +
                        "as select k1, k2, sum(v1) as v1 from test.mirror_shape_fail_base group by k1, k2",
                (mvName) -> {
                    MaterializedView mv = getMv(DB_NAME, (String) mvName);
                    TaskRun initial = buildMVTaskRun(mv, DB_NAME);
                    initial.getProperties().put(TaskRun.FORCE, "true");
                    initial.initStatus(UUIDUtil.genUUID().toString(), System.currentTimeMillis());
                    Assertions.assertEquals(Constants.TaskRunState.SUCCESS, initial.executeTaskRun(),
                            "the initial eager refresh must succeed");
                    Assertions.assertTrue(mv.getRangePartitionMap().getPartitionNames().contains("p20210501_20210502"));
                    Assertions.assertTrue(mv.getRangePartitionMap().getPartitionNames().contains("p20210601_20210602"));
                    mv.getRefreshScheme().setLastFreshnessConfirmedAt(System.currentTimeMillis());

                    // Enable mirror via ALTER MV; the next refresh drops the 31 May day partitions and
                    // creates the coarse May partition, while June day partitions stay untouched.
                    starRocksAssert.alterMvProperties(
                            "ALTER MATERIALIZED VIEW test.mv_mirror_shape_fail " +
                                    "SET ('enable_mv_mirror_base_partition' = 'true')");

                    failAdds.set(true);
                    TaskRun failedRun = buildMVTaskRun(mv, DB_NAME);
                    failedRun.initStatus(UUIDUtil.genUUID().toString(), System.currentTimeMillis());
                    Assertions.assertThrows(DmlException.class, failedRun::executeTaskRun,
                            "the refresh must fail when the replacement partition cannot be created");

                    // May day partitions were dropped and freshness was invalidated before the drop,
                    // while June base partition versions remain intact.
                    Assertions.assertFalse(
                            mv.getRangePartitionMap().getPartitionNames().contains("p20210501_20210502"),
                            "the destructive drop must have happened before the failure");
                    Assertions.assertEquals(0L, mv.getRefreshScheme().getLastFreshnessConfirmedAt(),
                            "confirmed freshness must be invalidated before the first drop");
                    Map<String, MaterializedView.BasePartitionInfo> trackedBaseVersions =
                            mv.getRefreshScheme().getAsyncRefreshContext()
                                    .getBaseTableVisibleVersionMap().get(baseTable.getId());
                    Assertions.assertNotNull(trackedBaseVersions);
                    Assertions.assertFalse(trackedBaseVersions.containsKey("p202105"),
                            "affected May base partition version must be cleared before drop");
                    Assertions.assertTrue(trackedBaseVersions.containsKey("p20210601"),
                            "untouched June day1 version must be preserved: " + trackedBaseVersions.keySet());
                    Assertions.assertTrue(trackedBaseVersions.containsKey("p20210602"),
                            "untouched June day2 version must be preserved: " + trackedBaseVersions.keySet());

                    // A normal non-force recovery refresh automatically recreates and materializes ONLY May,
                    // without re-refreshing untouched June daily partitions.
                    failAdds.set(false);
                    TaskRun recovery = buildMVTaskRun(mv, DB_NAME);
                    recovery.initStatus(UUIDUtil.genUUID().toString(), System.currentTimeMillis());
                    Assertions.assertEquals(Constants.TaskRunState.SUCCESS, recovery.executeTaskRun(),
                            "the non-force recovery refresh must succeed");

                    Set<String> afterPartitions = mv.getRangePartitionMap().getPartitionNames();
                    Assertions.assertEquals(
                            Sets.newHashSet(COARSE_MAY, "p20210601_20210602", "p20210602_20210603"),
                            afterPartitions);
                    MVPCTRefreshProcessor processor = getPartitionBasedRefreshProcessor(recovery);
                    MVTaskRunExtraMessage extraMessage = processor.getMVTaskRunExtraMessage();
                    Assertions.assertEquals(Sets.newHashSet(COARSE_MAY), extraMessage.getMvPartitionsToRefresh(),
                            "recovery should materialize only the replaced May partition, not June: "
                                    + extraMessage.getMvPartitionsToRefresh());
                    Assertions.assertTrue(mv.getRefreshScheme().getAsyncRefreshContext()
                                    .getMvPartitionNameRefBaseTablePartitionMap()
                                    .containsKey(COARSE_MAY),
                            "the coarse May partition must be materialized");
                    Assertions.assertTrue(mv.isActive(), "mv inactive: " + mv.getInactiveReason());
                });
    }
}
