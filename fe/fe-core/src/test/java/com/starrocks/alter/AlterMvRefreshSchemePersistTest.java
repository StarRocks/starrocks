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

package com.starrocks.alter;

import com.google.common.collect.Sets;
import com.starrocks.catalog.BaseTableInfo;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.persist.ChangeMaterializedViewRefreshSchemeLog;
import com.starrocks.persist.OperationType;
import com.starrocks.scheduler.Constants;
import com.starrocks.scheduler.ExecuteOption;
import com.starrocks.scheduler.SubmitResult;
import com.starrocks.scheduler.Task;
import com.starrocks.scheduler.TaskBuilder;
import com.starrocks.scheduler.TaskManager;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MVTestBase;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

public class AlterMvRefreshSchemePersistTest extends MVTestBase {
    private static final String MV_NAME = "mv_refresh_scheme";
    private static final BaseTableInfo SEEDED_EXTERNAL_TABLE =
            new BaseTableInfo("hive_catalog", "hive_db", "hive_table", "hive_table:1");

    @BeforeAll
    public static void beforeClass() throws Exception {
        MVTestBase.beforeClass();
        starRocksAssert.withTable("CREATE TABLE t_refresh_scheme (dt date, k1 int, v1 int) DUPLICATE KEY(dt, k1) " +
                "PARTITION BY date_trunc('day', dt) DISTRIBUTED BY HASH(k1) BUCKETS 1 " +
                "PROPERTIES('replication_num' = '1')");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW " + MV_NAME + " PARTITION BY dt " +
                "DISTRIBUTED BY HASH(k1) BUCKETS 1 REFRESH MANUAL " +
                "AS SELECT dt, k1, sum(v1) AS sv FROM t_refresh_scheme GROUP BY dt, k1");
        UtFrameUtils.setUpForPersistTest();
    }

    @AfterAll
    public static void afterClass() {
        UtFrameUtils.tearDownForPersisTest();
    }

    @Test
    public void testAlterToAsyncKeepsVersionMaps() throws Exception {
        new MockUp<TaskManager>() {
            @Mock
            public SubmitResult executeTask(String taskName, ExecuteOption option) {
                return new SubmitResult(null, SubmitResult.SubmitStatus.SUBMITTED);
            }
        };
        MaterializedView mv = starRocksAssert.getMv(DB_NAME, MV_NAME);
        long baseTableId = getTable(DB_NAME, "t_refresh_scheme").getId();
        seedVersionMaps(mv.getRefreshScheme().getAsyncRefreshContext(), baseTableId);

        starRocksAssert.ddl("ALTER MATERIALIZED VIEW " + MV_NAME +
                " REFRESH ASYNC START('2122-12-31 00:00:00') EVERY(INTERVAL 1 HOUR)");
        UtFrameUtils.PseudoJournalReplayer.resetFollowerJournalQueue();
        starRocksAssert.ddl("ALTER MATERIALIZED VIEW " + MV_NAME + " REFRESH ASYNC");

        MaterializedView.AsyncRefreshContext context = mv.getRefreshScheme().getAsyncRefreshContext();
        assertVersionMapsKept(context, baseTableId);
        Assertions.assertTrue(mv.isLoadTriggeredRefresh());
        Assertions.assertFalse(context.isDefineStartTime());
        Task task = GlobalStateMgr.getCurrentState().getTaskManager().getTask(TaskBuilder.getMvTaskName(mv.getId()));
        Assertions.assertEquals(Constants.TaskType.EVENT_TRIGGERED, task.getType());
        Assertions.assertNull(task.getSchedule());

        ChangeMaterializedViewRefreshSchemeLog log = (ChangeMaterializedViewRefreshSchemeLog) UtFrameUtils
                .PseudoJournalReplayer.replayNextJournal(OperationType.OP_CHANGE_MATERIALIZED_VIEW_REFRESH_SCHEME);
        mv.getRefreshScheme().setAsyncRefreshContext(new MaterializedView.AsyncRefreshContext());
        GlobalStateMgr.getCurrentState().getAlterJobMgr().replayChangeMaterializedViewRefreshScheme(log);
        assertVersionMapsKept(mv.getRefreshScheme().getAsyncRefreshContext(), baseTableId);
        Assertions.assertTrue(mv.isLoadTriggeredRefresh());
        Assertions.assertFalse(mv.getRefreshScheme().getAsyncRefreshContext().isDefineStartTime());
    }

    @Test
    public void testAlterToEveryAndManualKeepVersionMaps() throws Exception {
        MaterializedView mv = starRocksAssert.getMv(DB_NAME, MV_NAME);
        long baseTableId = getTable(DB_NAME, "t_refresh_scheme").getId();
        seedVersionMaps(mv.getRefreshScheme().getAsyncRefreshContext(), baseTableId);

        starRocksAssert.ddl("ALTER MATERIALIZED VIEW " + MV_NAME +
                " REFRESH ASYNC START('2122-12-31 00:00:00') EVERY(INTERVAL 2 HOUR)");
        MaterializedView.AsyncRefreshContext context = mv.getRefreshScheme().getAsyncRefreshContext();
        assertVersionMapsKept(context, baseTableId);
        Assertions.assertTrue(context.isDefineStartTime());
        Assertions.assertEquals(Utils.getLongFromDateTime(LocalDateTime.of(2122, 12, 31, 0, 0)), context.getStartTime());
        Assertions.assertEquals(2, context.getStep());
        Assertions.assertEquals("HOUR", context.getTimeUnit());

        starRocksAssert.ddl("ALTER MATERIALIZED VIEW " + MV_NAME + " REFRESH MANUAL");
        context = mv.getRefreshScheme().getAsyncRefreshContext();
        Assertions.assertEquals(MaterializedView.RefreshType.MANUAL, mv.getRefreshScheme().getType());
        assertVersionMapsKept(context, baseTableId);
        Assertions.assertEquals(2, context.getStep());
        Assertions.assertEquals("HOUR", context.getTimeUnit());
    }

    private static void seedVersionMaps(MaterializedView.AsyncRefreshContext context, long baseTableId) {
        context.getBaseTableVisibleVersionMap().put(baseTableId,
                new HashMap<>(Map.of("p20261001", new MaterializedView.BasePartitionInfo(1L, 7L, 100L))));
        context.getBaseTableInfoVisibleVersionMap().put(SEEDED_EXTERNAL_TABLE,
                new HashMap<>(Map.of("p1", new MaterializedView.BasePartitionInfo(-1L, 3L, 200L))));
        context.getMvPartitionNameRefBaseTablePartitionMap().put("p20261001", Sets.newHashSet("p20261001"));
    }

    private static void assertVersionMapsKept(MaterializedView.AsyncRefreshContext context, long baseTableId) {
        Assertions.assertEquals(Set.of(baseTableId), context.getBaseTableVisibleVersionMap().keySet());
        Assertions.assertEquals(7L,
                context.getBaseTableVisibleVersionMap().get(baseTableId).get("p20261001").getVersion());
        Assertions.assertEquals(Set.of(SEEDED_EXTERNAL_TABLE), context.getBaseTableInfoVisibleVersionMap().keySet());
        Assertions.assertEquals(3L,
                context.getBaseTableInfoVisibleVersionMap().get(SEEDED_EXTERNAL_TABLE).get("p1").getVersion());
        Assertions.assertEquals(Set.of("p20261001"),
                context.getMvPartitionNameRefBaseTablePartitionMap().get("p20261001"));
    }
}
