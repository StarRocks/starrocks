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

package com.starrocks.scheduler;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.ListPartitionInfo;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.catalog.Table;
import com.starrocks.mv.pct.BaseToMVPartitionMapping;
import com.starrocks.qe.ConnectContext;
import com.starrocks.scheduler.mv.pct.MVPCTRefreshProcessor;
import com.starrocks.scheduler.mv.pct.PCTRefreshScope;
import com.starrocks.scheduler.persist.MVTaskRunExtraMessage;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.RefreshMaterializedViewStatement;
import com.starrocks.sql.common.ListPartitionDiffer;
import com.starrocks.sql.common.PListCell;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.rewrite.ScalarOperatorFunctions;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MVTestBase;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.sql.plan.PlanTestBase;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.utframe.LockProbe;
import com.starrocks.utframe.MockedPartitionValueQuery;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer.MethodName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

import java.time.LocalDate;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

@TestMethodOrder(MethodName.class)
public class PCTRefreshListPartitionOlapTest extends MVTestBase {
    private static String T1;
    private static String T2;
    private static String T3;
    private static String T4;
    private static String T5;
    private static String T6;
    private static String S2;
    private static String TT1;
    private static String TT2;

    @BeforeAll
    public static void beforeClass() throws Exception {
        MVTestBase.beforeClass();
        // table whose partitions have multiple values
        T1 = "CREATE TABLE t1 (\n" +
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
        T2 = "CREATE TABLE t2 (\n" +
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
        // table whose partitions have only single values
        S2 = "CREATE TABLE s2 (\n" +
                "      id BIGINT,\n" +
                "      age SMALLINT,\n" +
                "      dt VARCHAR(10),\n" +
                "      province VARCHAR(64) not null\n" +
                ")\n" +
                "DUPLICATE KEY(id)\n" +
                "PARTITION BY LIST (dt) (\n" +
                "     PARTITION p1 VALUES IN (\"20240101\") ,\n" +
                "     PARTITION p2 VALUES IN (\"20240102\") ,\n" +
                "     PARTITION p3 VALUES IN (\"20240103\") \n" +
                ")\n" +
                "DISTRIBUTED BY RANDOM\n";
        // table whose partitions have multi columns
        T3 = "CREATE TABLE t3 (\n" +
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
        // table with partition expression whose partitions have multiple values
        T4 = "CREATE TABLE t4 (\n" +
                    "      id BIGINT,\n" +
                    "      age SMALLINT,\n" +
                    "      dt VARCHAR(10),\n" +
                    "      province VARCHAR(64) not null\n" +
                    ")\n" +
                    "DUPLICATE KEY(id)\n" +
                    "PARTITION BY (province) \n" +
                    "DISTRIBUTED BY RANDOM\n";
        // table with partition expression whose partitions have multi columns
        T5 = "CREATE TABLE t5 (\n" +
                    "      id BIGINT,\n" +
                    "      age SMALLINT,\n" +
                    "      dt VARCHAR(10) not null,\n" +
                    "      province VARCHAR(64) not null\n" +
                    ")\n" +
                    "DUPLICATE KEY(id)\n" +
                    "PARTITION BY (province, dt) \n" +
                    "DISTRIBUTED BY RANDOM\n";
        // table with partition expression whose partitions have multi columns(nullable partition columns)
        T6 = "CREATE TABLE t6 (\n" +
                    "      id BIGINT,\n" +
                    "      age SMALLINT,\n" +
                    "      dt VARCHAR(10),\n" +
                    "      province VARCHAR(64)\n" +
                    ")\n" +
                    "DUPLICATE KEY(id)\n" +
                    "PARTITION BY (province, dt) \n" +
                    "DISTRIBUTED BY RANDOM\n";
        // table with partition expression whose partitions have multi columns
        TT1 = "CREATE TABLE tt1 (\n" +
                " id BIGINT,\n" +
                " age SMALLINT,\n" +
                " dt date not null,\n" +
                " province VARCHAR(64) not null\n" +
                ")\n" +
                "PARTITION BY (province, dt) \n" +
                "DISTRIBUTED BY RANDOM\n";
        // table whose partitions have multi columns
        TT2 = "CREATE TABLE tt2 (\n" +
                " id BIGINT,\n" +
                " age SMALLINT,\n" +
                " dt date not null,\n" +
                " province VARCHAR(64) not null\n" +
                ")\n" +
                "PARTITION BY LIST (province, dt) (\n" +
                "     PARTITION p1 VALUES IN ((\"beijing\", \"2024-01-01\")),\n" +
                "     PARTITION p2 VALUES IN ((\"guangdong\", \"2024-01-01\")), \n" +
                "     PARTITION p3 VALUES IN ((\"beijing\", \"2024-01-02\")),\n" +
                "     PARTITION p4 VALUES IN ((\"guangdong\", \"2024-01-02\")) \n" +
                ")\n" +
                "DISTRIBUTED BY RANDOM\n";
    }

    private ExecPlan getExecPlan(TaskRun taskRun) {
        try {
            MVPCTRefreshProcessor processor = getProcessor(taskRun);
            MvTaskRunContext mvContext = processor.getMvContext();
            ExecPlan execPlan = mvContext.getExecPlan();
            return execPlan;
        } catch (Exception e) {
            e.printStackTrace();
            Assertions.fail();
            return null;
        }
    }

    private MVPCTRefreshProcessor getProcessor(TaskRun taskRun) {
        try {
            initAndExecuteTaskRun(taskRun);
            return getPartitionBasedRefreshProcessor(taskRun);
        } catch (Exception e) {
            e.printStackTrace();
            Assertions.fail();
            return null;
        }
    }

    private ExecPlan getExecPlanAfterInsert(TaskRun taskRun, String insertSql) {
        try {
            executeInsertSql(connectContext, insertSql);
        } catch (Exception e) {
            Assertions.fail();
            return null;
        }
        ExecPlan execPlan = getExecPlan(taskRun);
        Assertions.assertTrue(execPlan != null);
        return execPlan;
    }

    private void assertRefreshScopeMatchesExtraMessage(MvTaskRunContext mvTaskRunContext, MVTaskRunExtraMessage message) {
        PCTRefreshScope refreshScope = mvTaskRunContext.getRefreshScope();
        Assertions.assertNotNull(refreshScope);
        Assertions.assertEquals(message.getMvPartitionsToRefresh(),
                refreshScope.getMvPartitionsToRefresh().getPartitionNames());
        Assertions.assertEquals(message.getRefBasePartitionsToRefreshMap(),
                refreshScope.getRefTablePartitionNames().getRefTablePartitionNames());

        Map<String, Set<String>> refreshScopeRefPartitions = refreshScope.getRefTableRefreshPartitions().entrySet().stream()
                .collect(Collectors.toMap(entry -> entry.getKey().getName(), entry -> entry.getValue().getPartitionNames()));
        Assertions.assertEquals(message.getRefBasePartitionsToRefreshMap(), refreshScopeRefPartitions);
    }

    @Test
    public void testRefreshNonPartitionedMV() {
        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        starRocksAssert.withTable(T2, () -> {
            starRocksAssert.withMaterializedView("create materialized view mv1\n" +
                                    "distributed by random \n" +
                                    "REFRESH DEFERRED MANUAL \n" +
                                    "as select dt, province, sum(age) from t2 group by dt, province;",
                        (obj) -> {
                            String mvName = (String) obj;
                            MaterializedView materializedView =
                                        ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                                                    .getTable(testDb.getFullName(), mvName));
                            Task task = TaskBuilder.buildMvTask(materializedView, testDb.getFullName());
                            TaskRun taskRun = TaskRunBuilder.newBuilder(task).build();

                            {
                                // no partition has changed, no need to refresh
                                ExecPlan execPlan = getExecPlan(taskRun);
                                Assertions.assertTrue(execPlan == null);
                            }

                            {
                                String insertSql = "insert into t2 partition(p1) values(1, 1, '2021-12-01', 'beijing');";
                                ExecPlan execPlan = getExecPlanAfterInsert(taskRun, insertSql);
                                String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                                PlanTestBase.assertContains(plan, "     TABLE: t2\n" +
                                            "     PREAGGREGATION: ON\n" +
                                            "     partitions=2/2");

                                Collection<Partition> partitions = materializedView.getPartitions();
                                Assertions.assertEquals(1, partitions.size());
                                // refresh again, refreshed partitions should not be refreshed again.
                                execPlan = getExecPlan(taskRun);
                                Assertions.assertTrue(execPlan == null);
                            }

                            {
                                // add a new partition
                                addListPartition("t2", "p3", "hangzhou");

                                String insertSql = "INSERT INTO t2 partition(p3) values(1, 1, '2022-01-01', 'hangzhou')";
                                ExecPlan execPlan = getExecPlanAfterInsert(taskRun, insertSql);
                                String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                                PlanTestBase.assertContains(plan, "     TABLE: t2\n" +
                                            "     PREAGGREGATION: ON\n" +
                                            "     partitions=3/3");
                                Collection<Partition> partitions = materializedView.getPartitions();
                                Assertions.assertEquals(1, partitions.size());
                            }
                        });
        });
    }

    /**
     * Collecting the base tables' partition cells reaches the connector for an external base table, so it must
     * not run inside the mv's read lock -- that lock is taken on the mv alone and only protects the mv's own
     * partition cells. Pinned on the property (never collected while any FE metadata lock is held) rather than
     * on where the call sits in the source, so it keeps holding if the code moves. An OLAP base table is enough
     * to pin it: the lock never covered the base tables either way.
     */
    @Test
    public void testBaseTablePartitionsAreCollectedBeforeTakingTheLock() {
        LockProbe probe = LockProbe.onAnyThread();
        new MockUp<ListPartitionDiffer>() {
            @Mock
            public Map<Table, BaseToMVPartitionMapping> syncBaseTablePartitionInfos(Invocation invocation) {
                probe.record("syncBaseTablePartitionInfos");
                return invocation.proceed();
            }
        };

        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        starRocksAssert.withTable(T2, () -> {
            starRocksAssert.withMaterializedView("create materialized view mv1\n" +
                            "partition by province \n" +
                            "distributed by random \n" +
                            "REFRESH DEFERRED MANUAL \n" +
                            "as select dt, province, sum(age) from t2 group by dt, province;",
                    (obj) -> {
                        String mvName = (String) obj;
                        MaterializedView materializedView =
                                ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                                        .getTable(testDb.getFullName(), mvName));
                        Task task = TaskBuilder.buildMvTask(materializedView, testDb.getFullName());
                        TaskRun taskRun = TaskRunBuilder.newBuilder(task).build();

                        String insertSql = "insert into t2 partition(p1) values(1, 1, '2021-12-01', 'beijing');";
                        Assertions.assertNotNull(getExecPlanAfterInsert(taskRun, insertSql));

                        probe.assertReachedOutsideTheLock("syncBaseTablePartitionInfos",
                                "collecting base table partitions goes through the connector for an external base " +
                                        "table and must not run under the mv's lock");
                    });
        });
    }

    @Test
    public void testRefreshSingleColumnMVWithSingleValues() {
        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        starRocksAssert.withTable(T2, () -> {
            starRocksAssert.withMaterializedView("create materialized view mv1\n" +
                                    "partition by province \n" +
                                    "distributed by random \n" +
                                    "REFRESH DEFERRED MANUAL \n" +
                                    "properties ('partition_refresh_number' = '-1')" +
                                    "as select dt, province, sum(age) from t2 group by dt, province;",
                        (obj) -> {
                            String mvName = (String) obj;
                            MaterializedView materializedView =
                                        ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                                                    .getTable(testDb.getFullName(), mvName));
                            Task task = TaskBuilder.buildMvTask(materializedView, testDb.getFullName());
                            TaskRun taskRun = TaskRunBuilder.newBuilder(task).build();

                            {
                                // no partition has changed, no need to refresh
                                ExecPlan execPlan = getExecPlan(taskRun);
                                Assertions.assertTrue(execPlan == null);
                            }

                            {
                                String insertSql = "insert into t2 partition(p1) values(1, 1, '2021-12-01', 'beijing');";
                                ExecPlan execPlan = getExecPlanAfterInsert(taskRun, insertSql);
                                String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                                PlanTestBase.assertContains(plan, "     TABLE: t2\n" +
                                            "     PREAGGREGATION: ON\n" +
                                            "     partitions=1/2");

                                Collection<Partition> partitions = materializedView.getPartitions();
                                Assertions.assertEquals(2, partitions.size());
                                // refresh again, refreshed partitions should not be refreshed again.
                                execPlan = getExecPlan(taskRun);
                                Assertions.assertTrue(execPlan == null);
                            }

                            {
                                // add a new partition
                                addListPartition("t2", "p3", "hangzhou");

                                String insertSql = "INSERT INTO t2 partition(p3) values(1, 1, '2022-01-01', 'hangzhou')";
                                ExecPlan execPlan = getExecPlanAfterInsert(taskRun, insertSql);
                                String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                                PlanTestBase.assertContains(plan, "     TABLE: t2\n" +
                                            "     PREAGGREGATION: ON\n" +
                                            "     partitions=1/3");
                                Collection<Partition> partitions = materializedView.getPartitions();
                                Assertions.assertEquals(3, partitions.size());
                            }
                        });
        });
    }

    @Test
    public void testRefreshSingleColumnWithMultiValues() {
        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        starRocksAssert.withTable(T1, () -> {
            starRocksAssert.withMaterializedView("create materialized view mv1\n" +
                                    "partition by province \n" +
                                    "distributed by random \n" +
                                    "REFRESH DEFERRED MANUAL \n" +
                                    "properties ('partition_refresh_number' = '-1')" +
                                    "as select dt, province, sum(age) from t1 group by dt, province;",
                        (obj) -> {
                            String mvName = (String) obj;
                            MaterializedView materializedView =
                                        ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                                                    .getTable(testDb.getFullName(), mvName));
                            Task task = TaskBuilder.buildMvTask(materializedView, testDb.getFullName());
                            TaskRun taskRun = TaskRunBuilder.newBuilder(task).build();

                            {
                                // no partition has changed, no need to refresh
                                ExecPlan execPlan = getExecPlan(taskRun);
                                Assertions.assertTrue(execPlan == null);
                            }

                            {
                                String insertSql = "insert into t1 partition(p1) values(1, 1, '2021-12-01', 'beijing');";
                                ExecPlan execPlan = getExecPlanAfterInsert(taskRun, insertSql);
                                String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                                PlanTestBase.assertContains(plan, "     TABLE: t1\n" +
                                            "     PREAGGREGATION: ON\n" +
                                            "     partitions=1/2");

                                Collection<Partition> partitions = materializedView.getPartitions();
                                Assertions.assertEquals(2, partitions.size());
                                // refresh again, refreshed partitions should not be refreshed again.
                                execPlan = getExecPlan(taskRun);
                                Assertions.assertTrue(execPlan == null);
                            }

                            {
                                // add a new partition
                                addListPartition("t1", "p3", "hangzhou");

                                String insertSql = "INSERT INTO t1 partition(p3) values(1, 1, '2022-01-01', 'hangzhou')";
                                ExecPlan execPlan = getExecPlanAfterInsert(taskRun, insertSql);
                                String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                                PlanTestBase.assertContains(plan, "     TABLE: t1\n" +
                                            "     PREAGGREGATION: ON\n" +
                                            "     partitions=1/3");
                                Collection<Partition> partitions = materializedView.getPartitions();
                                Assertions.assertEquals(3, partitions.size());
                            }
                        });
        });
    }

    @Test
    public void testRefreshMultiColumnsMV1() {
        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        starRocksAssert.withTable(T3, () -> {
            starRocksAssert.withMaterializedView("create materialized view mv1\n" +
                                    "partition by province \n" +
                                    "distributed by random \n" +
                                    "REFRESH DEFERRED MANUAL \n" +
                                    "properties ('partition_refresh_number' = '-1')" +
                                    "as select dt, province, sum(age) from t3 group by dt, province;",
                        (obj) -> {
                            String mvName = (String) obj;
                            MaterializedView materializedView =
                                        ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                                                    .getTable(testDb.getFullName(), mvName));
                            Task task = TaskBuilder.buildMvTask(materializedView, testDb.getFullName());
                            TaskRun taskRun = TaskRunBuilder.newBuilder(task).build();

                            {
                                // no partition has changed, no need to refresh
                                ExecPlan execPlan = getExecPlan(taskRun);
                                Assertions.assertTrue(execPlan == null);
                            }

                            {
                                String insertSql = "insert into t3 partition(p1) values(1, 1, '2024-01-01', 'beijing');";
                                ExecPlan execPlan = getExecPlanAfterInsert(taskRun, insertSql);

                                String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                                PlanTestBase.assertContains(plan, "  0:OlapScanNode\n" +
                                            "     TABLE: t3\n" +
                                            "     PREAGGREGATION: ON\n" +
                                            "     partitions=2/4");

                                Collection<Partition> partitions = materializedView.getPartitions();
                                Assertions.assertEquals(2, partitions.size());
                                // refresh again, refreshed partitions should not be refreshed again.
                                execPlan = getExecPlan(taskRun);
                                Assertions.assertTrue(execPlan == null);
                            }

                            {
                                String insertSql = "insert into t3 partition(p1) values(1, 1, '2024-01-01', 'beijing');";
                                executeInsertSql(connectContext, insertSql);
                                insertSql = "insert into t3 partition(p3) values(1, 1, '2024-01-02', 'beijing');";
                                executeInsertSql(connectContext, insertSql);

                                ExecPlan execPlan = getExecPlan(taskRun);
                                String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                                PlanTestBase.assertContains(plan, "     TABLE: t3\n" +
                                            "     PREAGGREGATION: ON\n" +
                                            "     partitions=2/4");

                                Collection<Partition> partitions = materializedView.getPartitions();
                                Assertions.assertEquals(2, partitions.size());
                                // refresh again, refreshed partitions should not be refreshed again.
                                execPlan = getExecPlan(taskRun);
                                Assertions.assertTrue(execPlan == null);
                            }

                            {
                                // add a new partition
                                addListPartition("t3", "p5", "hangzhou", "2022-01-01");
                                String insertSql = "INSERT INTO t3 partition(p5) values(1, 1, '2022-01-01', 'hangzhou')";
                                ExecPlan execPlan = getExecPlanAfterInsert(taskRun, insertSql);
                                String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                                PlanTestBase.assertContains(plan, "     TABLE: t3\n" +
                                            "     PREAGGREGATION: ON\n" +
                                            "     partitions=1/5");
                                Collection<Partition> partitions = materializedView.getPartitions();
                                Assertions.assertEquals(3, partitions.size());
                            }
                        });
        });
    }

    @Test
    public void testRefreshMultiColumnsMV2() {
        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        starRocksAssert.withTable(T3, () -> {
            starRocksAssert.withMaterializedView("create materialized view mv1\n" +
                                    "partition by dt \n" +
                                    "distributed by random \n" +
                                    "REFRESH DEFERRED MANUAL \n" +
                                    "properties ('partition_refresh_number' = '-1')" +
                                    "as select dt, province, sum(age) from t3 group by dt, province;",
                        (obj) -> {
                            String mvName = (String) obj;
                            MaterializedView materializedView =
                                        ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                                                    .getTable(testDb.getFullName(), mvName));
                            Task task = TaskBuilder.buildMvTask(materializedView, testDb.getFullName());
                            TaskRun taskRun = TaskRunBuilder.newBuilder(task).build();

                            {
                                // no partition has changed, no need to refresh
                                ExecPlan execPlan = getExecPlan(taskRun);
                                Assertions.assertTrue(execPlan == null);
                            }

                            {
                                String insertSql = "insert into t3 values (1, 1, '2024-01-01', 'beijing')," +
                                            "(2, 20, '2024-01-01', 'guangdong'), (3, 30, '2024-01-02', 'guangdong');";
                                ExecPlan execPlan = getExecPlanAfterInsert(taskRun, insertSql);

                                String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                                PlanTestBase.assertContains(plan, "     TABLE: t3\n" +
                                            "     PREAGGREGATION: ON\n" +
                                            "     partitions=4/4");

                                Collection<Partition> partitions = materializedView.getPartitions();
                                Assertions.assertEquals(2, partitions.size());
                                // refresh again, refreshed partitions should not be refreshed again.
                                execPlan = getExecPlan(taskRun);
                                Assertions.assertTrue(execPlan == null);
                            }

                            {
                                String insertSql = "insert into t3 partition(p1) values(1, 1, '2024-01-01', 'beijing');";
                                executeInsertSql(connectContext, insertSql);
                                insertSql = "insert into t3 partition(p3) values(1, 1, '2024-01-02', 'beijing');";
                                executeInsertSql(connectContext, insertSql);

                                ExecPlan execPlan = getExecPlan(taskRun);
                                String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                                PlanTestBase.assertContains(plan, "     TABLE: t3\n" +
                                            "     PREAGGREGATION: ON\n" +
                                            "     partitions=4/4");

                                Collection<Partition> partitions = materializedView.getPartitions();
                                Assertions.assertEquals(2, partitions.size());
                                // refresh again, refreshed partitions should not be refreshed again.
                                execPlan = getExecPlan(taskRun);
                                Assertions.assertTrue(execPlan == null);
                            }

                            {
                                // add a new partition
                                addListPartition("t3", "p5", "hangzhou", "2024-01-01");
                                String insertSql = "INSERT INTO t3 partition(p5) values(1, 1, '2024-01-01', 'hangzhou')";
                                ExecPlan execPlan = getExecPlanAfterInsert(taskRun, insertSql);
                                String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                                PlanTestBase.assertContains(plan, "     TABLE: t3\n" +
                                            "     PREAGGREGATION: ON\n" +
                                            "     partitions=3/5");
                                Collection<Partition> partitions = materializedView.getPartitions();
                                Assertions.assertEquals(2, partitions.size());
                            }
                        });
        });
    }

    @Test
    public void testRefreshSingleColumnMVWithPartitionExpr() {
        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        starRocksAssert.withTable(T4, () -> {
            starRocksAssert.withMaterializedView("create materialized view mv1\n" +
                                    "partition by province \n" +
                                    "distributed by random \n" +
                                    "REFRESH DEFERRED MANUAL \n" +
                                    "properties ('partition_refresh_number' = '-1')" +
                                    "as select dt, province, sum(age) from t4 group by dt, province;",
                        (obj) -> {
                            String mvName = (String) obj;
                            MaterializedView materializedView =
                                        ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                                                    .getTable(testDb.getFullName(), mvName));
                            Task task = TaskBuilder.buildMvTask(materializedView, testDb.getFullName());
                            TaskRun taskRun = TaskRunBuilder.newBuilder(task).build();

                            {
                                // no partition has changed, no need to refresh
                                ExecPlan execPlan = getExecPlan(taskRun);
                                Assertions.assertTrue(execPlan == null);
                            }

                            {
                                addListPartition("t4", "p1", "beijing");
                                String insertSql = "insert into t4 partition(p1) values(1, 1, '2021-12-01', 'beijing');";
                                ExecPlan execPlan = getExecPlanAfterInsert(taskRun, insertSql);
                                String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                                PlanTestBase.assertContains(plan, "     TABLE: t4\n" +
                                            "     PREAGGREGATION: ON\n" +
                                            "     partitions=1/1");

                                Collection<Partition> partitions = materializedView.getPartitions();
                                Assertions.assertEquals(1, partitions.size());
                                // refresh again, refreshed partitions should not be refreshed again.
                                execPlan = getExecPlan(taskRun);
                                Assertions.assertTrue(execPlan == null);
                            }

                            {
                                // add a new partition
                                addListPartition("t4", "p3", "hangzhou");

                                String insertSql = "INSERT INTO t4 partition(p3) values(1, 1, '2022-01-01', 'hangzhou')";
                                ExecPlan execPlan = getExecPlanAfterInsert(taskRun, insertSql);
                                String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                                PlanTestBase.assertContains(plan, "     TABLE: t4\n" +
                                            "     PREAGGREGATION: ON\n" +
                                            "     partitions=1/2");
                                Collection<Partition> partitions = materializedView.getPartitions();
                                Assertions.assertEquals(2, partitions.size());
                            }
                        });
        });
    }

    @Test
    public void testRefreshMultiColumnsMVWithPartitionExpr() {
        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        starRocksAssert.withTable(T5, () -> {
            starRocksAssert.withMaterializedView("create materialized view mv1\n" +
                                    "partition by province \n" +
                                    "distributed by random \n" +
                                    "REFRESH DEFERRED MANUAL \n" +
                                    "properties ('partition_refresh_number' = '-1')" +
                                    "as select dt, province, sum(age) from t5 group by dt, province;",
                        (obj) -> {
                            String mvName = (String) obj;
                            MaterializedView materializedView =
                                        ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                                                    .getTable(testDb.getFullName(), mvName));
                            Task task = TaskBuilder.buildMvTask(materializedView, testDb.getFullName());
                            TaskRun taskRun = TaskRunBuilder.newBuilder(task).build();

                            {
                                // no partition has changed, no need to refresh
                                ExecPlan execPlan = getExecPlan(taskRun);
                                Assertions.assertTrue(execPlan == null);
                            }

                            {
                                // add a new partition
                                addListPartition("t5", "p1", "beijing", "2022-01-01");
                                String insertSql = "insert into t5 partition(p1) values(1, 1, '2021-12-01', 'beijing');";
                                ExecPlan execPlan = getExecPlanAfterInsert(taskRun, insertSql);

                                String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                                PlanTestBase.assertContains(plan, "     TABLE: t5\n" +
                                            "     PREAGGREGATION: ON\n" +
                                            "     partitions=1/1");

                                Collection<Partition> partitions = materializedView.getPartitions();
                                Assertions.assertEquals(1, partitions.size());
                                Assertions.assertTrue(partitions.iterator().next().getName().equals("p1"));
                                // refresh again, refreshed partitions should not be refreshed again.
                                execPlan = getExecPlan(taskRun);
                                Assertions.assertTrue(execPlan == null);
                            }

                            {
                                String insertSql = "insert into t5 partition(p1) values(1, 1, '2021-12-01', 'beijing');";
                                executeInsertSql(connectContext, insertSql);
                                addListPartition("t5", "p2", "beijing", "2022-01-02");
                                insertSql = "insert into t5 partition(p2) values(1, 1, '2021-12-02', 'beijing');";
                                executeInsertSql(connectContext, insertSql);

                                ExecPlan execPlan = getExecPlan(taskRun);
                                String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                                PlanTestBase.assertContains(plan, "     TABLE: t5\n" +
                                            "     PREAGGREGATION: ON\n" +
                                            "     partitions=2/2");

                                Collection<Partition> partitions = materializedView.getPartitions();
                                Assertions.assertEquals(1, partitions.size());
                                Assertions.assertTrue(partitions.iterator().next().getName().equals("p1"));
                                // refresh again, refreshed partitions should not be refreshed again.
                                execPlan = getExecPlan(taskRun);
                                Assertions.assertTrue(execPlan == null);
                            }

                            {
                                // add a new partition
                                addListPartition("t5", "p5", "hangzhou", "2022-01-01");
                                String insertSql = "INSERT INTO t5 partition(p5) values(1, 1, '2022-01-01', 'hangzhou')";
                                ExecPlan execPlan = getExecPlanAfterInsert(taskRun, insertSql);
                                String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                                PlanTestBase.assertContains(plan, "     TABLE: t5\n" +
                                            "     PREAGGREGATION: ON\n" +
                                            "     partitions=1/3");
                                Collection<Partition> partitions = materializedView.getPartitions();
                                Assertions.assertEquals(2, partitions.size());
                            }
                        });
        });
    }

    @Test
    public void testRefreshMultiBaseTablesWithSingleColumn() {
        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        starRocksAssert.withTables(ImmutableList.of(T2, T4), () -> {
            starRocksAssert.withMaterializedView("create materialized view mv1\n" +
                                    "partition by province \n" +
                                    "distributed by random \n" +
                                    "REFRESH DEFERRED MANUAL \n" +
                                    "properties ('partition_refresh_number' = '-1')" +
                                    "as " +
                                    "   select dt, province, sum(age) from t2 group by dt, province " +
                                    " union all " +
                                    "   select dt, province, sum(age) from t4 group by dt, province;",
                        (obj) -> {
                            String mvName = (String) obj;
                            MaterializedView materializedView =
                                        ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                                                    .getTable(testDb.getFullName(), mvName));
                            Task task = TaskBuilder.buildMvTask(materializedView, testDb.getFullName());
                            TaskRun taskRun = TaskRunBuilder.newBuilder(task).build();

                            {
                                // no partition has changed, no need to refresh
                                ExecPlan execPlan = getExecPlan(taskRun);
                                Assertions.assertTrue(execPlan == null);
                            }

                            {
                                // only one table has updated
                                String insertSql = "insert into t2 partition(p1) values(1, 1, '2021-12-01', 'beijing');";
                                ExecPlan execPlan = getExecPlanAfterInsert(taskRun, insertSql);
                                String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                                PlanTestBase.assertContains(plan, "     TABLE: t2\n" +
                                        "     PREAGGREGATION: ON\n" +
                                        "     PREDICATES: 4: province = 'beijing'\n" +
                                        "     partitions=1/2");
                                PlanTestBase.assertContains(plan, "     TABLE: t4\n" +
                                        "     PREAGGREGATION: ON\n" +
                                        "     PREDICATES: 9: province = 'beijing'\n" +
                                        "     partitions=0/0");

                                Collection<Partition> partitions = materializedView.getPartitions();
                                Assertions.assertEquals(2, partitions.size());
                                // refresh again, refreshed partitions should not be refreshed again.
                                execPlan = getExecPlan(taskRun);
                                Assertions.assertTrue(execPlan == null);
                            }

                            {
                                // t2 add a new partition
                                addListPartition("t2", "p3", "hangzhou");
                                String insertSql = "INSERT INTO t2 partition(p3) values(1, 1, '2022-01-01', 'hangzhou')";
                                executeInsertSql(connectContext, insertSql);

                                // t4 add a new partition
                                addListPartition("t4", "p3", "hangzhou");
                                insertSql = "INSERT INTO t4 partition(p3) values(1, 1, '2022-01-01', 'hangzhou')";
                                executeInsertSql(connectContext, insertSql);

                                ExecPlan execPlan = getExecPlan(taskRun);
                                String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                                PlanTestBase.assertContains(plan, "     TABLE: t2\n" +
                                            "     PREAGGREGATION: ON\n" +
                                            "     partitions=1/3");
                                PlanTestBase.assertContains(plan, "     TABLE: t4\n" +
                                            "     PREAGGREGATION: ON\n" +
                                            "     partitions=1/1");
                                Collection<Partition> partitions = materializedView.getPartitions();
                                Assertions.assertEquals(3, partitions.size());
                            }
                        });
        });
    }

    @Test
    public void testRefreshMultiBaseTablesWithMultiColumns() {
        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        starRocksAssert.withTables(ImmutableList.of(T1, T5), () -> {
            starRocksAssert.withMaterializedView("create materialized view mv1\n" +
                                    "partition by province \n" +
                                    "distributed by random \n" +
                                    "REFRESH DEFERRED MANUAL \n" +
                                    "properties ('partition_refresh_number' = '-1') \n" +
                                    "as select dt, province, sum(age) from t1 group by dt, province \n" +
                                    " union all\n" +
                                    " select dt, province, sum(age) from t5 group by dt, province",
                        (obj) -> {
                            String mvName = (String) obj;
                            MaterializedView materializedView =
                                        ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                                                    .getTable(testDb.getFullName(), mvName));
                            Task task = TaskBuilder.buildMvTask(materializedView, testDb.getFullName());
                            TaskRun taskRun = TaskRunBuilder.newBuilder(task).build();

                            {
                                // no partition has changed, no need to refresh
                                ExecPlan execPlan = getExecPlan(taskRun);
                                Assertions.assertTrue(execPlan == null);
                            }

                            {
                                // only t1 has updated
                                String insertSql = "insert into t1 partition(p1) values(1, 1, '2021-12-01', 'beijing');";
                                ExecPlan execPlan = getExecPlanAfterInsert(taskRun, insertSql);
                                String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                                PlanTestBase.assertContains(plan, "    TABLE: t1\n" +
                                        "     PREAGGREGATION: ON\n" +
                                        "     PREDICATES: 4: province IN ('chongqing', 'beijing')\n" +
                                        "     partitions=1/2");

                                Collection<Partition> partitions = materializedView.getPartitions();
                                Assertions.assertEquals(2, partitions.size());
                                // refresh again, refreshed partitions should not be refreshed again.
                                execPlan = getExecPlan(taskRun);
                                Assertions.assertTrue(execPlan == null);
                            }

                            {
                                // add a new partition
                                addListPartition("t1", "p3", "hangzhou");

                                String insertSql = "INSERT INTO t1 partition(p3) values(1, 1, '2022-01-01', 'hangzhou')";
                                ExecPlan execPlan = getExecPlanAfterInsert(taskRun, insertSql);
                                String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                                PlanTestBase.assertContains(plan, "     TABLE: t1\n" +
                                        "     PREAGGREGATION: ON\n" +
                                        "     PREDICATES: 4: province = 'hangzhou'\n" +
                                        "     partitions=1/3");
                                PlanTestBase.assertContains(plan, "     TABLE: t5\n" +
                                        "     PREAGGREGATION: ON\n" +
                                        "     PREDICATES: 9: province = 'hangzhou'\n" +
                                        "     partitions=0/0");
                                Collection<Partition> partitions = materializedView.getPartitions();
                                Assertions.assertEquals(3, partitions.size());
                            }

                            {
                                // t1 add a new partition
                                String insertSql = "INSERT INTO t1 partition(p3) values(1, 1, '2022-01-01', 'hangzhou')";
                                executeInsertSql(connectContext, insertSql);
                                // t5 add a new partition
                                addListPartition("t5", "p1", "beijing", "2022-01-01");
                                insertSql = "insert into t5 partition(p1) values(1, 1, '2021-12-01', 'beijing');";
                                executeInsertSql(connectContext, insertSql);

                                ExecPlan execPlan = getExecPlanAfterInsert(taskRun, insertSql);
                                String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                                PlanTestBase.assertContains(plan, "     TABLE: t1\n" +
                                            "     PREAGGREGATION: ON\n" +
                                            "     partitions=2/3\n" +
                                            "     rollup: t1");
                                PlanTestBase.assertContains(plan, "     TABLE: t5\n" +
                                            "     PREAGGREGATION: ON\n" +
                                            "     partitions=1/1");
                                Collection<Partition> partitions = materializedView.getPartitions();
                                Assertions.assertEquals(3, partitions.size());
                            }
                        });
        });
    }

    @Test
    public void testRefreshJoinWithMultiColumns1() {
        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        starRocksAssert.withTables(ImmutableList.of(T1, T5), () -> {
            starRocksAssert.withMaterializedView("create materialized view mv1\n" +
                                    "partition by province \n" +
                                    "distributed by random \n" +
                                    "REFRESH DEFERRED MANUAL \n" +
                                    "properties ('partition_refresh_number' = '-1') \n" +
                                    "as select t1.dt, t5.province, sum(t5.age) from t1 join t5 on t1.province=t5.province " +
                                    "group by t1.dt, t5.province \n",
                        (obj) -> {
                            String mvName = (String) obj;
                            MaterializedView materializedView =
                                        ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                                                    .getTable(testDb.getFullName(), mvName));
                            Task task = TaskBuilder.buildMvTask(materializedView, testDb.getFullName());
                            TaskRun taskRun = TaskRunBuilder.newBuilder(task).build();

                            {
                                // no partition has changed, no need to refresh
                                ExecPlan execPlan = getExecPlan(taskRun);
                                Assertions.assertTrue(execPlan == null);
                            }

                            {
                                // only t1 has updated
                                String insertSql = "insert into t1 partition(p1) values(1, 1, '2021-12-01', 'beijing');";
                                ExecPlan execPlan = getExecPlanAfterInsert(taskRun, insertSql);
                                String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                                PlanTestBase.assertContains(plan, "     TABLE: t1\n" +
                                        "     PREAGGREGATION: ON\n" +
                                        "     PREDICATES: 4: province IN ('chongqing', 'beijing')\n" +
                                        "     partitions=1/2");

                                Collection<Partition> partitions = materializedView.getPartitions();
                                Assertions.assertEquals(2, partitions.size());
                                // refresh again, refreshed partitions should not be refreshed again.
                                execPlan = getExecPlan(taskRun);
                                Assertions.assertTrue(execPlan == null);
                            }

                            {
                                // add a new partition
                                addListPartition("t1", "p3", "hangzhou");

                                String insertSql = "INSERT INTO t1 partition(p3) values(1, 1, '2022-01-01', 'hangzhou')";
                                ExecPlan execPlan = getExecPlanAfterInsert(taskRun, insertSql);
                                String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                                PlanTestBase.assertContains(plan, "     TABLE: t1\n" +
                                        "     PREAGGREGATION: ON\n" +
                                        "     PREDICATES: 4: province = 'hangzhou'\n" +
                                        "     partitions=1/3");
                                PlanTestBase.assertContains(plan, "     TABLE: t5\n" +
                                        "     PREAGGREGATION: ON\n" +
                                        "     PREDICATES: 8: province = 'hangzhou'\n" +
                                        "     partitions=0/0\n" +
                                        "     rollup: t5");
                                Collection<Partition> partitions = materializedView.getPartitions();
                                Assertions.assertEquals(3, partitions.size());
                            }

                            {
                                // t1 add a new partition
                                String insertSql = "INSERT INTO t1 partition(p3) values(1, 1, '2022-01-01', 'hangzhou')";
                                executeInsertSql(connectContext, insertSql);
                                // t5 add a new partition
                                addListPartition("t5", "p1", "beijing", "2022-01-01");
                                insertSql = "insert into t5 partition(p1) values(1, 1, '2022-01-01', 'beijing');";
                                executeInsertSql(connectContext, insertSql);

                                ExecPlan execPlan = getExecPlanAfterInsert(taskRun, insertSql);
                                String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                                PlanTestBase.assertContains(plan, "     TABLE: t1\n" +
                                            "     PREAGGREGATION: ON\n" +
                                            "     partitions=2/3");
                                PlanTestBase.assertContains(plan, "     TABLE: t5\n" +
                                            "     PREAGGREGATION: ON\n" +
                                            "     partitions=1/1");
                                Collection<Partition> partitions = materializedView.getPartitions();
                                Assertions.assertEquals(3, partitions.size());
                            }
                        });
        });
    }

    @Test
    public void testRefreshMVWithMultiNulllalbeColumns() {
        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        starRocksAssert.withTable(T6, () -> {
            starRocksAssert.withMaterializedView("create materialized view mv1\n" +
                                    "partition by province \n" +
                                    "distributed by random \n" +
                                    "REFRESH DEFERRED MANUAL \n" +
                                    "properties ('partition_refresh_number' = '-1')" +
                                    "as select dt, province, sum(age) from t6 group by dt, province;",
                        (obj) -> {
                            String mvName = (String) obj;
                            MaterializedView materializedView =
                                        ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                                                    .getTable(testDb.getFullName(), mvName));
                            Task task = TaskBuilder.buildMvTask(materializedView, testDb.getFullName());
                            TaskRun taskRun = TaskRunBuilder.newBuilder(task).build();

                            {
                                // no partition has changed, no need to refresh
                                ExecPlan execPlan = getExecPlan(taskRun);
                                Assertions.assertTrue(execPlan == null);
                            }

                            {
                                // add a new partition
                                addListPartition("t6", "p1", "beijing", "2022-01-01");
                                String insertSql = "insert into t6 partition(p1) values(1, 1, '2021-01-01', 'beijing');";
                                ExecPlan execPlan = getExecPlanAfterInsert(taskRun, insertSql);

                                String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                                PlanTestBase.assertContains(plan, "     TABLE: t6\n" +
                                            "     PREAGGREGATION: ON\n" +
                                            "     partitions=1/1");

                                Collection<Partition> partitions = materializedView.getPartitions();
                                Assertions.assertEquals(1, partitions.size());
                                Assertions.assertTrue(partitions.iterator().next().getName().equals("p1"));
                                // refresh again, refreshed partitions should not be refreshed again.
                                execPlan = getExecPlan(taskRun);
                                Assertions.assertTrue(execPlan == null);
                            }

                            {
                                String insertSql = "insert into t6 partition(p1) values(1, 1, '2021-12-01', 'beijing');";
                                executeInsertSql(connectContext, insertSql);
                                addListPartition("t6", "p2", "beijing", "2022-01-02");
                                insertSql = "insert into t6 partition(p2) values(1, 1, '2021-12-02', 'beijing');";
                                executeInsertSql(connectContext, insertSql);

                                ExecPlan execPlan = getExecPlan(taskRun);
                                String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                                PlanTestBase.assertContains(plan, "     TABLE: t6\n" +
                                            "     PREAGGREGATION: ON\n" +
                                            "     partitions=2/2");

                                Collection<Partition> partitions = materializedView.getPartitions();
                                Assertions.assertEquals(1, partitions.size());
                                Assertions.assertTrue(partitions.iterator().next().getName().equals("p1"));
                                // refresh again, refreshed partitions should not be refreshed again.
                                execPlan = getExecPlan(taskRun);
                                Assertions.assertTrue(execPlan == null);
                            }

                            {
                                // add a new partition
                                addListPartition("t6", "p5", "hangzhou", "2022-01-01");
                                String insertSql = "INSERT INTO t6 partition(p5) values(1, 1, '2022-01-01', 'hangzhou')";
                                ExecPlan execPlan = getExecPlanAfterInsert(taskRun, insertSql);
                                String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                                PlanTestBase.assertContains(plan, "     TABLE: t6\n" +
                                            "     PREAGGREGATION: ON\n" +
                                            "     partitions=1/3");
                                Collection<Partition> partitions = materializedView.getPartitions();
                                Assertions.assertEquals(2, partitions.size());
                            }

                            {
                                // add a null partition
                                addListPartition("t6", "p6", null, null);
                                String insertSql = "INSERT INTO t6 partition(p6) values(1, 1, NULL, NULL)";
                                ExecPlan execPlan = getExecPlanAfterInsert(taskRun, insertSql);
                                String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                                PlanTestBase.assertContains(plan, "    TABLE: t6\n" +
                                            "     PREAGGREGATION: ON\n" +
                                            "     partitions=1/4");
                                Collection<Partition> partitions = materializedView.getPartitions();
                                Assertions.assertEquals(3, partitions.size());
                            }
                        });
        });
    }

    @Test
    public void testPartialRefreshSingleColumnMVWithSingleValues1() {
        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        starRocksAssert.withTable(S2, () -> {
            starRocksAssert.withMaterializedView("create materialized view mv1\n" +
                            "partition by dt \n" +
                            "distributed by random \n" +
                            "REFRESH DEFERRED MANUAL \n" +
                            "properties ('partition_refresh_number' = '1')" +
                            "as select dt, province, sum(age) from s2 group by dt, province;",
                    (obj) -> {
                        String mvName = (String) obj;
                        MaterializedView materializedView = ((MaterializedView) GlobalStateMgr.getCurrentState()
                                .getLocalMetastore().getTable(testDb.getFullName(), mvName));
                        Task task = TaskBuilder.buildMvTask(materializedView, testDb.getFullName());
                        TaskRun taskRun = TaskRunBuilder.newBuilder(task).build();
                        ExecPlan execPlan = getExecPlan(taskRun);
                        Assertions.assertEquals(null, execPlan);
                        List<String> partitions =
                                materializedView.getPartitions().stream().map(Partition::getName).sorted()
                                        .collect(Collectors.toList());
                        Assertions.assertEquals("[p1, p2, p3]", partitions.toString());
                    });
        });
    }

    @Test
    public void testPartialRefreshSingleColumnMVWithSingleValues2() {
        starRocksAssert.withTable(S2, () -> {
            try {
                starRocksAssert.withMaterializedView("create materialized view mv1\n" +
                        "partition by dt \n" +
                        "distributed by random \n" +
                        "REFRESH DEFERRED MANUAL \n" +
                        "properties (" +
                        "   'partition_refresh_number' = '1'," +
                        "   'partition_ttl_number' = '1'" +
                        ")" +
                        "as select dt, province, sum(age) from s2 group by dt, province;");
                Assertions.fail();
            } catch (Exception e) {
                Assertions.assertTrue(e.getMessage().contains("Invalid parameter partition_ttl_number does not support " +
                        "non-range-partitioned materialized view"));
            }
        });
    }

    @Test
    public void testPartialRefreshSingleColumnMVWithSingleValues3() {
        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        starRocksAssert.withTable(S2, () -> {
            starRocksAssert.withMaterializedView("create materialized view mv1\n" +
                            "partition by dt \n" +
                            "distributed by random \n" +
                            "REFRESH DEFERRED MANUAL \n" +
                            "properties (" +
                            "   'partition_refresh_number' = '1'" +
                            ")" +
                            "as select dt, province, sum(age) from s2 group by dt, province;",
                    (obj) -> {
                        // update base table
                        {
                            String insertSQL = "INSERT INTO s2 partition(p1) values(1, 1, '20240101', 'beijing')";
                            executeInsertSql(insertSQL);
                            insertSQL = "INSERT INTO s2 partition(p2) values(2, 2, '20240102', 'nanjing')";
                            executeInsertSql(insertSQL);
                        }
                        String mvName = (String) obj;
                        MaterializedView materializedView = ((MaterializedView) GlobalStateMgr.getCurrentState()
                                .getLocalMetastore().getTable(testDb.getFullName(), mvName));
                        Task task = TaskBuilder.buildMvTask(materializedView, testDb.getFullName());
                        Map<String, String> props = Maps.newHashMap();
                        PListCell partitionValues = new PListCell("20240102");
                        props.put(TaskRun.PARTITION_VALUES, PListCell.batchSerialize(ImmutableSet.of(partitionValues)));
                        TaskRun taskRun = TaskRunBuilder.newBuilder(task)
                                .properties(props)
                                .build();
                        MVPCTRefreshProcessor processor = getProcessor(taskRun);
                        MvTaskRunContext mvTaskRunContext = processor.getMvContext();
                        Assertions.assertNull(mvTaskRunContext.getNextPartitionValues());
                        MVTaskRunExtraMessage message = mvTaskRunContext.status.getMvTaskRunExtraMessage();
                        Assertions.assertEquals("p2", message.getMvPartitionsToRefreshString());
                        Assertions.assertEquals(Map.of("test.s2", "p2"), message.getPlanBuilderMessage());
                        assertRefreshScopeMatchesExtraMessage(mvTaskRunContext, message);
                        ExecPlan execPlan = mvTaskRunContext.getExecPlan();
                        Assertions.assertNotEquals(null, execPlan);
                        String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                        PlanTestBase.assertContains(plan, "  0:OlapScanNode\n" +
                                "     TABLE: s2\n" +
                                "     PREAGGREGATION: ON\n" +
                                "     partitions=1/3");
                    });
        });
    }

    @Test
    public void testPartialRefreshSingleColumnMVWithSingleValuesMultiValues1() {
        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        starRocksAssert.withTable(T1, () -> {
            starRocksAssert.withMaterializedView("create materialized view mv1\n" +
                            "partition by province \n" +
                            "distributed by random \n" +
                            "REFRESH DEFERRED MANUAL \n" +
                            "properties ('partition_refresh_number' = '1')" +
                            "as select dt, province, sum(age) from t1 group by dt, province;",
                    (obj) -> {
                        {
                            String insertSql = "insert into t1 partition(p1) values(1, 1, '2021-12-01', 'beijing');";
                            executeInsertSql(insertSql);
                            insertSql = "INSERT INTO t1 partition(p3) values(1, 1, '2022-01-01', 'hangzhou')";
                            executeInsertSql(insertSql);
                        }

                        String mvName = (String) obj;
                        MaterializedView materializedView =
                                ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                                        .getTable(testDb.getFullName(), mvName));

                        Task task = TaskBuilder.buildMvTask(materializedView, testDb.getFullName());
                        Map<String, String> props = Maps.newHashMap();
                        PListCell partitionValues = new PListCell("beijing");
                        props.put(TaskRun.PARTITION_VALUES, PListCell.batchSerialize(ImmutableSet.of(partitionValues)));
                        TaskRun taskRun = TaskRunBuilder.newBuilder(task)
                                .properties(props)
                                .build();
                        MVPCTRefreshProcessor processor = getProcessor(taskRun);
                        MvTaskRunContext mvTaskRunContext = processor.getMvContext();
                        Assertions.assertNull(mvTaskRunContext.getNextPartitionValues());
                        MVTaskRunExtraMessage message = mvTaskRunContext.status.getMvTaskRunExtraMessage();
                        Assertions.assertEquals("p1", message.getMvPartitionsToRefreshString());
                        ExecPlan execPlan = mvTaskRunContext.getExecPlan();
                        Assertions.assertNotEquals(null, execPlan);
                        String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                        PlanTestBase.assertContains(plan, "  0:OlapScanNode\n" +
                                "     TABLE: t1\n" +
                                "     PREAGGREGATION: ON\n" +
                                "     partitions=1/2");
                    });
        });
    }

    @Test
    public void testPartialRefreshMultiColumnMV1() {
        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        starRocksAssert.withTable(T3, () -> {
            starRocksAssert.withMaterializedView("create materialized view mv1\n" +
                            "partition by province \n" +
                            "distributed by random \n" +
                            "REFRESH DEFERRED MANUAL \n" +
                            "properties ('partition_refresh_number' = '1')" +
                            "as select dt, province, sum(age) from t3 group by dt, province;",
                    (obj) -> {
                        {
                            String insertSql = "insert into t3 partition(p1) values(1, 1, '2024-01-01', 'beijing');";
                            executeInsertSql(insertSql);
                            insertSql = "insert into t3 partition(p3) values(1, 1, '2024-01-02', 'beijing');";
                            executeInsertSql(insertSql);
                        }
                        String mvName = (String) obj;
                        MaterializedView materializedView =
                                ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                                        .getTable(testDb.getFullName(), mvName));
                        Task task = TaskBuilder.buildMvTask(materializedView, testDb.getFullName());
                        Map<String, String> props = Maps.newHashMap();
                        // even base table has multi partition columns, mv only contain one column
                        PListCell partitionValues = new PListCell(ImmutableList.of(ImmutableList.of("beijing")));
                        props.put(TaskRun.PARTITION_VALUES, PListCell.batchSerialize(ImmutableSet.of(partitionValues)));
                        TaskRun taskRun = TaskRunBuilder.newBuilder(task)
                                .properties(props)
                                .build();
                        MVPCTRefreshProcessor processor = getProcessor(taskRun);
                        MvTaskRunContext mvTaskRunContext = processor.getMvContext();
                        Assertions.assertNull(mvTaskRunContext.getNextPartitionValues());
                        MVTaskRunExtraMessage message = mvTaskRunContext.status.getMvTaskRunExtraMessage();
                        Assertions.assertEquals("p1", message.getMvPartitionsToRefreshString());
                        ExecPlan execPlan = mvTaskRunContext.getExecPlan();
                        Assertions.assertNotEquals(null, execPlan);
                        String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
                        PlanTestBase.assertContains(plan, "  0:OlapScanNode\n" +
                                "     TABLE: t3\n" +
                                "     PREAGGREGATION: ON\n" +
                                "     partitions=2/4");
                    });
        });
    }

    @Test
    public void testRefreshWithDuplicatedPartitions() throws Exception {
        starRocksAssert.withTable("CREATE TABLE t1 (\n" +
                "    dt varchar(20),\n" +
                "    province string,\n" +
                "    num int\n" +
                ")\n" +
                "DUPLICATE KEY(dt)\n" +
                "PARTITION BY LIST(`dt`, `province`)\n" +
                "(\n" +
                "    PARTITION `p1` VALUES IN ((\"2020-07-01\", \"beijing\"), (\"2020-07-02\", \"beijing\")),\n" +
                "    PARTITION `p2` VALUES IN ((\"2020-07-01\", \"chengdu\"), (\"2020-07-03\", \"chengdu\")),\n" +
                "    PARTITION `p3` VALUES IN ((\"2020-07-02\", \"hangzhou\"), (\"2020-07-04\", \"hangzhou\"))\n" +
                ");");
        executeInsertSql("INSERT INTO t1 VALUES \n" +
                "    (\"2020-07-01\", \"beijing\",  1), (\"2020-07-01\", \"chengdu\",  2),\n" +
                "    (\"2020-07-02\", \"beijing\",  3), (\"2020-07-02\", \"hangzhou\", 4),\n" +
                "    (\"2020-07-03\", \"chengdu\",  1),\n" +
                "    (\"2020-07-04\", \"hangzhou\", 1)\n" +
                ";");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv1 \n" +
                "    PARTITION BY dt\n" +
                "    REFRESH DEFERRED MANUAL \n" +
                "    PROPERTIES (\n" +
                "        'partition_refresh_number' = '-1',\n" +
                "        \"replication_num\" = \"1\"\n" +
                "    )\n" +
                "    AS SELECT dt,province,sum(num) FROM t1 GROUP BY dt,province;\n");
        try {
            starRocksAssert.refreshMV("REFRESH MATERIALIZED VIEW mv1 WITH SYNC MODE;");
            MaterializedView mv =
                    ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                            .getTable("test", "mv1"));
            Assertions.assertEquals(3, mv.getPartitions().size());
            PartitionInfo partitionInfo = mv.getPartitionInfo();
            Assertions.assertTrue(partitionInfo instanceof ListPartitionInfo);
            ListPartitionInfo listPartitionInfo = (ListPartitionInfo) partitionInfo;
            Map<Long, List<List<String>>> idToMultiValues = listPartitionInfo.getIdToMultiValues();
            Assertions.assertEquals(3, idToMultiValues.size());
            Partition p1 = mv.getPartition("p1");
            Partition p2 = mv.getPartition("p2");
            Partition p3 = mv.getPartition("p3");
            List<List<String>> p1Values = ImmutableList.of(ImmutableList.of("2020-07-01"), ImmutableList.of("2020-07-02"));
            List<List<String>> p2Values = ImmutableList.of(ImmutableList.of("2020-07-03"));
            List<List<String>> p3Values = ImmutableList.of(ImmutableList.of("2020-07-04"));
            Assertions.assertEquals(p1Values, idToMultiValues.get(p1.getId()));
            Assertions.assertEquals(p2Values, idToMultiValues.get(p2.getId()));
            Assertions.assertEquals(p3Values, idToMultiValues.get(p3.getId()));

            // should not have any partitions to refresh after complete refresh
            Task task = TaskBuilder.buildMvTask(mv, "test");
            TaskRun taskRun = TaskRunBuilder.newBuilder(task).build();
            ExecPlan execPlan = getExecPlan(taskRun);
            Assertions.assertEquals(null, execPlan);

            // update old partitions of base table
            executeInsertSql("INSERT INTO t1 VALUES \n" +
                    "    (\"2020-07-01\", \"beijing\",  1), (\"2020-07-01\", \"chengdu\",  2),\n" +
                    "    (\"2020-07-02\", \"beijing\",  3), (\"2020-07-02\", \"hangzhou\", 4);\n");
            MVPCTRefreshProcessor processor = getProcessor(taskRun);
            MvTaskRunContext mvTaskRunContext = processor.getMvContext();
            Assertions.assertNull(mvTaskRunContext.getNextPartitionValues());
            MVTaskRunExtraMessage message = mvTaskRunContext.status.getMvTaskRunExtraMessage();
            Assertions.assertEquals("p1,p2,p3", message.getMvPartitionsToRefreshString());

            // update new partitions of base table
            addListPartition("t1", "p4", "2020-07-02", "shenzhen");
            addListPartition("t1", "p5", "2020-07-05", "shenzhen");
            executeInsertSql("INSERT INTO t1 partition(p4) VALUES  (\"2020-07-02\", \"shenzhen\", 3);");
            executeInsertSql("INSERT INTO t1 partition(p5) VALUES  (\"2020-07-05\", \"shenzhen\", 4);");
            processor = getProcessor(taskRun);
            mvTaskRunContext = processor.getMvContext();
            Assertions.assertNull(mvTaskRunContext.getNextPartitionValues());
            message = mvTaskRunContext.status.getMvTaskRunExtraMessage();
            Assertions.assertEquals("p1,p2,p3,p5", message.getMvPartitionsToRefreshString());
            starRocksAssert.dropTable("t1");
            starRocksAssert.dropMaterializedView("mv1");
        } catch (Exception e) {
            Assertions.fail(e.getMessage());
        }
    }

    @Test
    public void testCreateMVWithMultiPartitionColumns() {
        starRocksAssert.withTable(T3, () -> {
            starRocksAssert.withMaterializedView("create materialized view mv1\n" +
                    "partition by (province, dt) \n" +
                    "REFRESH DEFERRED MANUAL \n" +
                    "properties ('partition_refresh_number' = '-1')" +
                    "as select dt, province, sum(age) from t3 group by dt, province;");
            MaterializedView mv = starRocksAssert.getMv("test", "mv1");
            refreshMV("test", mv);
            starRocksAssert.dropMaterializedView("mv1");
        });
    }

    @Test
    public void testRefreshMVChecksRetentionConditionForEachPartitionValue() {
        // concat has an FE constant function, but the evaluator does not fold a call that mixes VARCHAR and CHAR
        // arguments. The retention condition then queries the partition values. The mv partition of p1 has a value
        // that satisfies the condition, so it is kept. The mv partition of p2 does not, so refresh does not create it,
        // and a refresh after TTL does not create it again.
        new MockedPartitionValueQuery(values -> values.get(0).equals("beijing"));
        starRocksAssert.withTable(T1, () -> {
            starRocksAssert.withMaterializedView("create materialized view mv_ttl_unevaluated\n" +
                    "partition by province \n" +
                    "distributed by random \n" +
                    "REFRESH DEFERRED MANUAL \n" +
                    "PROPERTIES ('partition_retention_condition' = " +
                    "'concat(province, CAST(\\'x\\' AS CHAR(1))) = \\'beijingx\\'')\n" +
                    "as select * from t1;");
            MaterializedView mv = starRocksAssert.getMv("test", "mv_ttl_unevaluated");
            ListPartitionInfo partitionInfo = (ListPartitionInfo) mv.getPartitionInfo();
            refreshMV("test", mv);
            Collection<Partition> partitions = mv.getVisiblePartitions();
            Assertions.assertEquals(1, partitions.size());
            Partition partition = partitions.iterator().next();
            String values = partitionInfo.getValuesFormat(partition.getId());
            Assertions.assertTrue(values.contains("\"beijing\"") && values.contains("\"chongqing\""), values);

            GlobalStateMgr.getCurrentState().getDynamicPartitionScheduler().runOnceForTest();
            refreshMV("test", mv);
            Assertions.assertEquals(List.of(partition.getId()),
                    mv.getVisiblePartitions().stream().map(Partition::getId).collect(Collectors.toList()));
            starRocksAssert.dropMaterializedView("mv_ttl_unevaluated");
        });
    }

    @Test
    public void testRefreshListPartitionMVWithMultiPartitionColumns() {
        starRocksAssert.withTable(T3, () -> {
            starRocksAssert.withMaterializedView("create materialized view test_mv1\n" +
                            "partition by (dt, province) \n" +
                            "distributed by random \n" +
                            "REFRESH DEFERRED MANUAL \n" +
                            "properties ('partition_refresh_number' = '1')" +
                            "as select dt, province, sum(age) from t3 group by dt, province;",
                    (obj) -> {
                        {
                            String sql = "REFRESH MATERIALIZED VIEW test_mv1 PARTITION (('20240101', 'beijing'), ('20240101', " +
                                    "'nanjing')) FORCE;";
                            RefreshMaterializedViewStatement statement =
                                    (RefreshMaterializedViewStatement) UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
                            Assertions.assertTrue(statement.isForceRefresh());
                            Assertions.assertNull(statement.getPartitionRangeDesc());
                            Set<PListCell> expect = ImmutableSet.of(
                                    new PListCell(ImmutableList.of(ImmutableList.of("20240101", "beijing"))),
                                    new PListCell(ImmutableList.of(ImmutableList.of("20240101", "nanjing")))
                            );
                            Assertions.assertEquals(expect, statement.getPartitionListDesc());
                        }
                    });
        });
    }

    private void withTablePartitions(String tableName) {
        if (tableName.equalsIgnoreCase("t6")) {
            addListPartition(tableName, "p1", "2024-01-01", "2024-01-01");
            addListPartition(tableName, "p2", "2024-01-02", "2024-01-01");
            addListPartition(tableName, "p3", "2024-01-01", "2024-01-02");
            addListPartition(tableName, "p4", "2024-01-02", "2024-01-02");
        } else {
            addListPartition(tableName, "p1", "beijing", "2024-01-01");
            addListPartition(tableName, "p2", "guangdong", "2024-01-01");
            addListPartition(tableName, "p3", "beijing", "2024-01-02");
            addListPartition(tableName, "p4", "guangdong", "2024-01-02");
        }
    }
    /**
     * Add the two partitions the retention tests expect to stay inside a one-month window: one for
     * today, one for the oldest retained day.
     *
     * <p>The window boundary is {@code current_date() - interval 1 month}, which the planner
     * re-evaluates on every statement, while these partitions keep whatever date they were created
     * with. Anchoring the older partition exactly on today's boundary therefore breaks whenever the
     * calendar day rolls over between creating it and planning the final query: it drops out of the
     * window, the MV no longer covers the query, and the plan grows a UNION against the base table.
     *
     * <p>So anchor it on <em>tomorrow's</em> boundary instead, which is still inside today's. Add
     * the day <em>before</em> subtracting the month, not after: month arithmetic clamps to the end
     * of the shorter month, so the two orders disagree on every month end that is followed by a
     * longer month. On 2026-09-30, {@code minusMonths(1).plusDays(1)} gives 2026-08-31 while the
     * post-rollover boundary is 2026-09-01 -- still outside, and still flaky.
     */
    private void addRetainedPartitions(String tableName) {
        addRetainedPartitions(tableName, LocalDate.now());
    }

    private void addRetainedPartitions(String tableName, LocalDate fixtureDate) {
        addListPartition(tableName, "p5", "guangdong", fixtureDate.toString(), true);
        addListPartition(tableName, "p6", "guangdong",
                fixtureDate.plusDays(1).minusMonths(1).toString(), true);
    }

    private void testMVRefreshWithTTLCondition(String tableName) {
        testMVRefreshWithTTLCondition(tableName, null, null, null, null);
    }

    private void testMVRefreshWithTTLCondition(String tableName, LocalDate fixtureDate, LocalDate queryDate,
                                              String expectedLowerBound, CalendarDateInput dateInput) {
        withTablePartitions(tableName);
        String mvCreateDdl = String.format("create materialized view test_mv1\n" +
                "partition by (dt) \n" +
                "distributed by random \n" +
                "REFRESH DEFERRED MANUAL \n" +
                "PROPERTIES ('partition_retention_condition' = 'dt >= current_date() - interval 1 month')\n " +
                "as select * from %s;", tableName);
        starRocksAssert.withMaterializedView(mvCreateDdl,
                () -> {
                    String mvName = "test_mv1";
                    MaterializedView mv = starRocksAssert.getMv("test", mvName);
                    String query = String.format("select * from %s ", tableName);
                    {
                        // all partitions are expired, no need to create partitions for mv
                        int dateReads = dateInput == null ? 0 : dateInput.reads;
                        MVPCTRefreshProcessor processor = refreshMV("test", mv);
                        if (dateInput != null) {
                            dateInput.assertReadSince(dateReads, true);
                        }
                        Assertions.assertEquals(0, mv.getVisiblePartitions().size());
                        Assertions.assertTrue(processor.getNextTaskRun() == null);
                        ExecPlan execPlan = processor.getMvContext().getExecPlan();
                        Assertions.assertTrue(execPlan == null);
                        String plan = getFragmentPlan(query);
                        PlanTestBase.assertContains(plan, String.format("TABLE: %s\n" +
                                "     PREAGGREGATION: ON\n" +
                                "     partitions=4/4", tableName));
                    }

                    {
                        // add new partitions
                        if (fixtureDate == null) {
                            addRetainedPartitions(tableName);
                        } else {
                            addRetainedPartitions(tableName, fixtureDate);
                        }
                        String plan = getFragmentPlan(query);
                        PlanTestBase.assertContains(plan, String.format("TABLE: %s\n" +
                                "     PREAGGREGATION: ON\n" +
                                "     partitions=6/6", tableName));
                    }

                    {
                        String alterMVSql = String.format("alter materialized view %s set (" +
                                "'query_rewrite_consistency' = 'loose')", mvName);
                        starRocksAssert.alterMvProperties(alterMVSql);
                        String plan = getFragmentPlan(query);
                        PlanTestBase.assertContains(plan, String.format("TABLE: %s\n" +
                                "     PREAGGREGATION: ON\n" +
                                "     partitions=6/6", tableName));
                    }

                    {
                        String alterMVSql = String.format("alter materialized view %s set (" +
                                "'query_rewrite_consistency' = 'force_mv')", mvName);
                        starRocksAssert.alterMvProperties(alterMVSql);
                        String plan = getFragmentPlan(query);
                        PlanTestBase.assertContains(plan, ":UNION");
                        PlanTestBase.assertContains(plan, String.format("TABLE: %s\n" +
                                "     PREAGGREGATION: ON\n" +
                                "     PREDICATES: ", tableName));
                        PlanTestBase.assertContains(plan, "TABLE: test_mv1\n" +
                                "     PREAGGREGATION: ON\n" +
                                "     partitions=0/0");

                    }

                    int dateReads = dateInput == null ? 0 : dateInput.reads;
                    refreshMV("test", mv);
                    if (dateInput != null) {
                        dateInput.assertReadSince(dateReads, true);
                        Assertions.assertEquals(2, mv.getVisiblePartitions().size());
                        Set<String> retainedDates = mv.getListPartitionItems().getPartitions().stream()
                                .flatMap(cell -> ((PListCell) cell.cell()).getPartitionItems().stream())
                                .map(values -> values.get(0))
                                .collect(Collectors.toSet());
                        Assertions.assertEquals(ImmutableSet.of(fixtureDate.toString(), expectedLowerBound), retainedDates);
                        // The query-only rollover must not execute a second refresh.
                        dateInput.setDate(queryDate);
                    }
                    {
                        String plan = getFragmentPlan(query);
                        PlanTestBase.assertContains(plan, ":UNION");
                        PlanTestBase.assertContains(plan, String.format("TABLE: %s\n" +
                                "     PREAGGREGATION: ON\n" +
                                "     PREDICATES: ", tableName));
                        PlanTestBase.assertContains(plan, "TABLE: test_mv1\n" +
                                "     PREAGGREGATION: ON\n" +
                                "     partitions=2/2");
                    }
                    {
                        String query2 = String.format("select * from %s where dt >= current_date() - interval 1 month ",
                                tableName);
                        dateReads = dateInput == null ? 0 : dateInput.reads;
                        String plan = getFragmentPlan(query2);
                        if (dateInput != null) {
                            dateInput.assertReadSince(dateReads, false);
                        }
                        PlanTestBase.assertNotContains(plan, ":UNION");
                        PlanTestBase.assertContains(plan, "     TABLE: test_mv1\n");
                    }
                    if (dateInput != null) {
                        // This explicit calendar bound is independent of the fixture's month arithmetic.
                        String query2 = String.format("select * from %s where dt >= DATE '%s'",
                                tableName, expectedLowerBound);
                        String plan = getFragmentPlan(query2);
                        PlanTestBase.assertNotContains(plan, ":UNION");
                        PlanTestBase.assertContains(plan, "     TABLE: test_mv1\n");
                    }
                });
    }

    private static class CalendarDateInput extends MockUp<ScalarOperatorFunctions> {
        private final Thread testThread = Thread.currentThread();
        private final ThreadLocal<LocalDate> date = new ThreadLocal<>();
        private int reads;
        private ConnectContext lastContext;

        private void setDate(LocalDate value) {
            date.set(value);
        }

        @Mock
        public ConstantOperator curDate(Invocation invocation) {
            if (Thread.currentThread() != testThread) {
                return invocation.proceed();
            }
            LocalDate value = date.get();
            if (value == null) {
                return invocation.proceed();
            }
            reads++;
            lastContext = ConnectContext.get();
            return ConstantOperator.createDateOrNull(value.atStartOfDay());
        }

        private void assertReadSince(int previousReads, boolean isRefresh) {
            Assertions.assertTrue(reads > previousReads,
                    "current_date must consume " + date.get() + " during " + (isRefresh ? "refresh" : "query"));
            Assertions.assertNotNull(lastContext);
            if (isRefresh) {
                Assertions.assertNotSame(connectContext, lastContext, "refresh must use its own TaskRun context");
            } else {
                Assertions.assertSame(connectContext, lastContext, "query must use the test connection context");
            }
        }
    }

    private void testMVRefreshWithTTLConditionCalendarBoundary(String tableDdl) {
        String[][] boundaries = {
                {"2026-09-15", "2026-09-16", "2026-08-16"},
                {"2026-09-30", "2026-10-01", "2026-09-01"},
                {"2028-02-29", "2028-03-01", "2028-02-01"}
        };
        ConnectContext previousContext = ConnectContext.get();
        CalendarDateInput dateInput = new CalendarDateInput();
        try {
            for (String[] boundary : boundaries) {
                LocalDate fixtureDate = LocalDate.parse(boundary[0]);
                LocalDate queryDate = LocalDate.parse(boundary[1]);
                for (boolean refreshAfterRollover : new boolean[] {true, false}) {
                    dateInput.setDate(refreshAfterRollover ? queryDate : fixtureDate);
                    starRocksAssert.withTable(tableDdl, obj -> testMVRefreshWithTTLCondition(
                            (String) obj, fixtureDate, queryDate, boundary[2], dateInput));
                }
            }
        } finally {
            dateInput.date.remove();
            if (previousContext == null) {
                ConnectContext.remove();
            } else {
                previousContext.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void testMVRefreshWithTTLConditionCalendarBoundaryTT1() {
        testMVRefreshWithTTLConditionCalendarBoundary(TT1);
    }

    @Test
    public void testMVRefreshWithTTLConditionCalendarBoundaryTT2() {
        testMVRefreshWithTTLConditionCalendarBoundary(TT2);
    }

    @Test
    public void testMVRefreshWithTTLConditionTT1() {
        starRocksAssert.withTable(TT1,
                (obj) -> {
                    String tableName = (String) obj;
                    testMVRefreshWithTTLCondition(tableName);
                });
    }

    @Test
    public void testMVRefreshWithTTLConditionTT2() {
        starRocksAssert.withTable(TT2,
                (obj) -> {
                    String tableName = (String) obj;
                    testMVRefreshWithTTLCondition(tableName);
                });
    }

    private void testMVRefreshWithLooseMode(String tableName) {
        withTablePartitions(tableName);
        String mvCreateDdl = String.format("create materialized view test_mv1\n" +
                "partition by (dt) \n" +
                "distributed by random \n" +
                "REFRESH DEFERRED MANUAL \n" +
                "as select * from %s;", tableName);
        starRocksAssert.withMaterializedView(mvCreateDdl,
                () -> {
                    String mvName = "test_mv1";
                    MaterializedView mv = starRocksAssert.getMv("test", mvName);
                    String query = String.format("select * from %s ", tableName);
                    {
                        // all partitions are expired, no need to create partitions for mv
                        MVPCTRefreshProcessor processor = refreshMV("test", mv);
                        Assertions.assertEquals(2, mv.getVisiblePartitions().size());
                        Assertions.assertTrue(processor.getNextTaskRun() == null);
                        String plan = getFragmentPlan(query);
                        PlanTestBase.assertContains(plan, "TABLE: test_mv1\n" +
                                "     PREAGGREGATION: ON\n" +
                                "     partitions=2/2");
                    }

                    {
                        String alterMVSql = String.format("alter materialized view %s set (" +
                                "'query_rewrite_consistency' = 'loose')", mvName);
                        starRocksAssert.alterMvProperties(alterMVSql);
                    }

                    {
                        // add new partitions
                        addRetainedPartitions(tableName);
                        String plan = getFragmentPlan(query);
                        PlanTestBase.assertContains(plan, ":UNION");
                        PlanTestBase.assertContains(plan, String.format("TABLE: %s\n" +
                                "     PREAGGREGATION: ON\n" +
                                "     partitions=2/6", tableName));
                        PlanTestBase.assertContains(plan, "TABLE: test_mv1\n" +
                                "     PREAGGREGATION: ON\n" +
                                "     partitions=2/2");
                    }

                    {
                        String query2 = String.format("select * from %s where dt >= current_date() - interval 1 month ",
                                tableName);
                        String plan = getFragmentPlan(query2);
                        PlanTestBase.assertNotContains(plan, ":UNION");
                        PlanTestBase.assertContains(plan, String.format("TABLE: %s\n", tableName));
                        PlanTestBase.assertContains(plan, "partitions=2/6");
                    }
                });
    }

    @Test
    public void testMVRefreshWithLooseModeTT1() {
        starRocksAssert.withTable(TT1,
                (obj) -> {
                    String tableName = (String) obj;
                    testMVRefreshWithLooseMode(tableName);
                });
    }

    @Test
    public void testMVRefreshWithLooseModeTT2() {
        starRocksAssert.withTable(TT2,
                (obj) -> {
                    String tableName = (String) obj;
                    testMVRefreshWithLooseMode(tableName);
                });
    }

    @Test
    public void testMVRefreshWithOnePartitionAndOneUnPartitionTable1() throws Exception {
        String partitionTable = "CREATE TABLE partition_table (dt1 date, int1 int)\n" +
                "PARTITION BY list(dt1) (\n" +
                "     PARTITION p1 VALUES IN (\"2025-05-16\") ,\n" +
                "     PARTITION p2 VALUES IN (\"2025-05-17\") \n" +
                ")\n";
        String partitionTableValue = "insert into partition_table partition(p1) values('2025-05-16', 1);";
        String mvQuery = "CREATE MATERIALIZED VIEW test_mv1 " +
                "PARTITION BY (dt1) " +
                "REFRESH DEFERRED MANUAL PROPERTIES (\"partition_refresh_number\"=\"1\")\n" +
                "AS SELECT dt1,sum(int1) from partition_table group by dt1 union all\n" +
                "SELECT dt2,sum(int2) from non_partition_table group by dt2;";
        testMVRefreshWithOnePartitionAndOneUnPartitionTable(partitionTable, partitionTableValue, mvQuery,
                "     TABLE: partition_table\n" +
                        "     PREAGGREGATION: ON\n" +
                        "     PREDICATES: 1: dt1 = '2025-05-17'\n" +
                        "     partitions=1/2",
                "     TABLE: non_partition_table\n" +
                        "     PREAGGREGATION: ON\n" +
                        "     PREDICATES: 4: dt2 = '2025-05-17'\n" +
                        "     partitions=1/1");
    }

    @Test
    public void testMVRefreshWithOnePartitionAndOneUnPartitionTable2() throws Exception {
        String partitionTable = "CREATE TABLE partition_table (dt1 date, int1 int, str1 string)\n" +
                "PARTITION BY list(dt1, str1) (\n" +
                "     PARTITION p1 VALUES IN ((\"2025-05-16\", \"hangzhou\")),\n" +
                "     PARTITION p2 VALUES IN ((\"2025-05-17\", \"guangzhou\")) \n" +
                ")\n";
        String partitionTableValue = "insert into partition_table partition(p1) values('2025-05-16', 1, 'hangzhou');";
        String mvQuery = "CREATE MATERIALIZED VIEW test_mv1 " +
                "PARTITION BY (dt1) " +
                "REFRESH DEFERRED MANUAL PROPERTIES (\"partition_refresh_number\"=\"1\")\n" +
                "AS SELECT dt1,sum(int1) from partition_table group by dt1 union all\n" +
                "SELECT dt2,sum(int2) from non_partition_table group by dt2;";
        testMVRefreshWithOnePartitionAndOneUnPartitionTable(partitionTable, partitionTableValue, mvQuery,
                "     TABLE: partition_table\n" +
                        "     PREAGGREGATION: ON\n" +
                        "     PREDICATES: 1: dt1 = '2025-05-17'\n" +
                        "     partitions=1/2",
                "     TABLE: non_partition_table\n" +
                        "     PREAGGREGATION: ON\n" +
                        "     PREDICATES: 5: dt2 = '2025-05-17'\n" +
                        "     partitions=1/1");
    }

    private void testMVWithDuplicatedPartitionNames(String sql1,
                                                    String sql2,
                                                    String mvName) throws Exception {
        starRocksAssert.withTable("CREATE TABLE `s1` (\n" +
                "  `col1` varchar(100),\n"  +
                "  `col2` varchar(100),\n" +
                "  `col3` bigint(20) \n" +
                ") PARTITION BY (`col1`)");
        starRocksAssert.withTable("CREATE TABLE `s2` (\n" +
                "  `col1` varchar(100),\n"  +
                "  `col2` varchar(100),\n" +
                "  `col3` bigint(20) \n" +
                ") PARTITION BY (`col1`)");
        executeInsertSql(sql1);
        executeInsertSql(sql2);

        List<String> s1PartitionNames = extractColumnValues(sql1, 0);
        addListPartition("s1", s1PartitionNames);

        List<String> s2PartitionNames = extractColumnValues(sql2, 0);
        addListPartition("s2", s2PartitionNames);
        starRocksAssert.withRefreshedMaterializedView(String.format("CREATE MATERIALIZED VIEW %s\n" +
                        "PARTITION BY col1\n" +
                        "REFRESH DEFERRED MANUAL \n" +
                        "PROPERTIES (\n" +
                        "    \"partition_refresh_number\" = \"-1\"\n" +
                        ")\n" +
                        "AS\n" +
                        "select t1.col1, t1.col2 from s1 as t1 left join s2 as t2 on t1.col1 = t2.col1;\n",
                mvName));
        starRocksAssert.dropTable("s1");
        starRocksAssert.dropTable("s2");
        starRocksAssert.dropMaterializedView(mvName);
    }

    @Test
    public void testCreateMVWithDuplicatedPartitionNames1() throws Exception {
        String query1 = "insert into s1 values('demo-diu.com', 'b', 2), " +
                "('demo-dIu.com', 'a', 1) , ('demo-Diu.com', 'b', 2), ('demo-DIU.com', 'a', 1), " +
                "('demo-diu.com', 'b', 2);";
        String query2 = "insert into s2 values('demo-DIU.com', 'a', 1) , ('demo-diu.com', 'b', 2), " +
                "('demo-dIU.com', 'a', 1) , ('demo-Diu.com', 'b', 2);";
        testMVWithDuplicatedPartitionNames(query1, query2, "test_mv1");
    }

    @Test
    public void testCreateMVWithDuplicatedPartitionNames2() throws Exception {
        String query1 = "insert into s1 values('demo-diu.com', 'b', 2), " +
                "('demo-DIU.com', 'a', 1) , ('demo-diu.com', 'b', 2);";
        String query2 = "insert into s2 values('demo-diu.com', 'b', 2), " +
                "('demo-dIu.com', 'a', 1) , ('demo-Diu.com', 'b', 2), ('demo-DIU.com', 'a', 1), " +
                "('demo-diu.com', 'b', 2);";
        testMVWithDuplicatedPartitionNames(query1, query2, "test_mv2");
    }

    @Test
    public void testMVDropPartitions() throws Exception {
        starRocksAssert.withTable("CREATE TABLE t1 (\n" +
                "    dt varchar(20),\n" +
                "    province string,\n" +
                "    num int\n" +
                ")\n" +
                "DUPLICATE KEY(dt)\n" +
                "PARTITION BY LIST(`dt`, `province`)\n" +
                "(\n" +
                "    PARTITION `p1` VALUES IN ((\"2020-07-01\", \"beijing\"), (\"2020-07-02\", \"beijing\")),\n" +
                "    PARTITION `p2` VALUES IN ((\"2020-07-01\", \"chengdu\"), (\"2020-07-03\", \"chengdu\")),\n" +
                "    PARTITION `p3` VALUES IN ((\"2020-07-02\", \"hangzhou\"), (\"2020-07-04\", \"hangzhou\"))\n" +
                ");");
        executeInsertSql("INSERT INTO t1 VALUES \n" +
                "    (\"2020-07-01\", \"beijing\",  1), (\"2020-07-01\", \"chengdu\",  2),\n" +
                "    (\"2020-07-02\", \"beijing\",  3), (\"2020-07-02\", \"hangzhou\", 4),\n" +
                "    (\"2020-07-03\", \"chengdu\",  1),\n" +
                "    (\"2020-07-04\", \"hangzhou\", 1)\n" +
                ";");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv1 \n" +
                "    PARTITION BY dt\n" +
                "    REFRESH DEFERRED MANUAL \n" +
                "    PROPERTIES (\n" +
                "        'partition_refresh_number' = '-1',\n" +
                "        \"replication_num\" = \"1\"\n" +
                "    )\n" +
                "    AS SELECT dt,province,sum(num) FROM t1 GROUP BY dt,province;\n");
        starRocksAssert.refreshMV("REFRESH MATERIALIZED VIEW mv1 WITH SYNC MODE;");
        MaterializedView mv = getMv("mv1");
        Assertions.assertEquals(3, mv.getPartitions().size());
        PartitionInfo partitionInfo = mv.getPartitionInfo();
        Assertions.assertTrue(partitionInfo instanceof ListPartitionInfo);
        ListPartitionInfo listPartitionInfo = (ListPartitionInfo) partitionInfo;
        Map<Long, List<List<String>>> idToMultiValues = listPartitionInfo.getIdToMultiValues();
        Assertions.assertEquals(3, idToMultiValues.size());
        Set<String> partitionNames = mv.getPartitionNames();
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        for (String partitionName : partitionNames) {
            mv.dropPartition(db.getId(), partitionName, false);
        }
        Assertions.assertEquals(0, mv.getPartitions().size());
    }

    @Test
    public void testMVForceRefresh() throws Exception {
        String partitionTable = "CREATE TABLE list_t1 (dt1 date, int1 int)\n" +
                "PARTITION BY list(dt1) (\n" +
                "     PARTITION p1 VALUES IN (\"2025-05-16\") ,\n" +
                "     PARTITION p2 VALUES IN (\"2025-05-17\") \n" +
                ")\n";
        starRocksAssert.withTable(partitionTable);
        String[] sqls = {
                "insert into list_t1 partition(p1) values('2025-05-16', 1);",
                "insert into list_t1 partition(p2) values('2025-05-17', 1);"
        };
        for (String sql : sqls) {
            executeInsertSql(sql);
        }

        String mvQuery = "CREATE MATERIALIZED VIEW test_mv1 " +
                "PARTITION BY (dt1) " +
                "REFRESH DEFERRED MANUAL PROPERTIES (\"partition_refresh_number\"=\"-1\")\n" +
                "AS SELECT dt1,sum(int1) from list_t1 group by dt1 \n";
        starRocksAssert.withMaterializedView(mvQuery);
        MaterializedView mv = getMv("test_mv1");

        TaskRun taskRun = buildMVTaskRun(mv, "test");
        ExecPlan execPlan;
        // explain without force
        {
            execPlan = getMVRefreshExecPlan(taskRun);
            Assertions.assertNotNull(execPlan);

            refreshMV("test", mv);
            execPlan = getMVRefreshExecPlan(taskRun);
            Assertions.assertNull(execPlan);

            String plan = explainMVRefreshExecPlan(mv, "explain refresh materialized " +
                    "view test_mv1;");
            Assertions.assertTrue(plan.contains("PLAN NOT AVAILABLE"));
        }

        // refresh with force
        Map<String, String> props = taskRun.getProperties();
        props.put(TaskRun.FORCE, "true");
        // explain with refresh
        {
            ExecuteOption executeOption = new ExecuteOption(taskRun.getTask());
            Map<String, String> explainProps = executeOption.getTaskRunProperties();
            explainProps.put(TaskRun.FORCE, "true");

            execPlan =
                    getMVRefreshExecPlan(mv, "explain refresh materialized view test_mv1 " +
                            "force;");
            Assertions.assertNotNull(execPlan);

            String plan = explainMVRefreshExecPlan(mv, executeOption, "explain refresh materialized view test_mv1 " +
                    "force;");
            Assertions.assertTrue(plan.contains("MVToRefreshedPartitions: [p1, p2]"));

            // after refresh, still can refresh with force
            execPlan = getMVRefreshExecPlan(taskRun, true);
            execPlan.getExplainString(TExplainLevel.NORMAL);
            PlanTestBase.assertContains(plan, "     TABLE: list_t1\n" +
                    "     PREAGGREGATION: ON\n" +
                    "     partitions=2/2");
            Assertions.assertNotNull(execPlan);

            refreshMV("test", mv);

            // after refresh, still can refresh with force
            execPlan = getMVRefreshExecPlan(taskRun, true);
            execPlan.getExplainString(TExplainLevel.NORMAL);
            PlanTestBase.assertContains(plan, "     TABLE: list_t1\n" +
                    "     PREAGGREGATION: ON\n" +
                    "     partitions=2/2");
            Assertions.assertNotNull(execPlan);
        }
    }

    @Test
    public void testMVForcePartialRefresh() throws Exception {
        String partitionTable = "CREATE TABLE list_t1 (dt1 date, int1 int)\n" +
                "PARTITION BY list(dt1) (\n" +
                "     PARTITION p1 VALUES IN (\"2025-05-16\") ,\n" +
                "     PARTITION p2 VALUES IN (\"2025-05-17\") \n" +
                ")\n";
        starRocksAssert.withTable(partitionTable);
        String[] sqls = {
                "insert into list_t1 partition(p1) values('2025-05-16', 1);",
                "insert into list_t1 partition(p2) values('2025-05-17', 1);"
        };
        for (String sql : sqls) {
            executeInsertSql(sql);
        }

        String mvQuery = "CREATE MATERIALIZED VIEW test_mv1 " +
                "PARTITION BY (dt1) " +
                "REFRESH DEFERRED MANUAL PROPERTIES (\"partition_refresh_number\"=\"-1\")\n" +
                "AS SELECT dt1,sum(int1) from list_t1 group by dt1 \n";
        starRocksAssert.withMaterializedView(mvQuery);
        MaterializedView mv = getMv("test_mv1");

        TaskRun taskRun = buildMVTaskRun(mv, "test");
        // partial refresh with force
        Map<String, String> props = taskRun.getProperties();
        props.put(TaskRun.PARTITION_VALUES,
                PListCell.batchSerialize(ImmutableSet.of(new PListCell("2025-05-16"))));

        ExecPlan execPlan;
        // explain without force
        {
            execPlan = getMVRefreshExecPlan(taskRun);
            Assertions.assertNotNull(execPlan);

            refreshMV("test", mv);
            execPlan = getMVRefreshExecPlan(taskRun);
            Assertions.assertNull(execPlan);

            String plan = explainMVRefreshExecPlan(mv, "explain refresh materialized " +
                    "view test_mv1 partition ('2025-05-16');");
            Assertions.assertTrue(plan.contains("PLAN NOT AVAILABLE"));
        }

        // explain with partial refresh
        {
            ExecuteOption executeOption = new ExecuteOption(taskRun.getTask());
            Map<String, String> explainProps = executeOption.getTaskRunProperties();
            explainProps.put(TaskRun.PARTITION_VALUES,
                    PListCell.batchSerialize(ImmutableSet.of(new PListCell("2025-05-16"))));
            explainProps.put(TaskRun.FORCE, "true");

            execPlan =
                    getMVRefreshExecPlan(mv, "explain refresh materialized view test_mv1 " +
                            "partition ('2025-05-16') force;");
            Assertions.assertNotNull(execPlan);

            String plan = explainMVRefreshExecPlan(mv, executeOption, "explain refresh materialized view test_mv1 " +
                    "partition ('2025-05-16') force;");
            Assertions.assertTrue(plan.contains("MVToRefreshedPartitions: [p1]"));

            // after refresh, still can refresh with force
            execPlan = getMVRefreshExecPlan(taskRun, true);
            execPlan.getExplainString(TExplainLevel.NORMAL);
            PlanTestBase.assertContains(plan, "     TABLE: list_t1\n" +
                    "     PREAGGREGATION: ON\n" +
                    "     partitions=1/2");
            Assertions.assertNotNull(execPlan);

            refreshMV("test", mv);

            // after refresh, still can refresh with force
            execPlan = getMVRefreshExecPlan(taskRun, true);
            execPlan.getExplainString(TExplainLevel.NORMAL);
            PlanTestBase.assertContains(plan, "     TABLE: list_t1\n" +
                    "     PREAGGREGATION: ON\n" +
                    "     partitions=1/2");
            Assertions.assertNotNull(execPlan);
        }
    }

    /**
     * A list-partitioned mv maps 1:1 onto its base partitions, so a dropped base partition takes the mv partition
     * that held its rows with it and leaves nothing to recompute.
     */
    @Test
    public void testDropBaseListPartitionDropsMvPartitionWithoutRefresh() {
        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        starRocksAssert.withTable(T2, () -> {
            starRocksAssert.withMaterializedView("create materialized view mv1\n" +
                            "partition by province \n" +
                            "distributed by random \n" +
                            "REFRESH DEFERRED MANUAL \n" +
                            "as select dt, province, sum(age) from t2 group by dt, province;",
                    (obj) -> {
                        String mvName = (String) obj;
                        MaterializedView materializedView =
                                ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                                        .getTable(testDb.getFullName(), mvName));
                        Task task = TaskBuilder.buildMvTask(materializedView, testDb.getFullName());
                        TaskRun taskRun = TaskRunBuilder.newBuilder(task).build();

                        getExecPlanAfterInsert(taskRun,
                                "insert into t2 partition(p1) values(1, 1, '2021-12-01', 'beijing');");
                        getExecPlanAfterInsert(taskRun,
                                "insert into t2 partition(p2) values(2, 2, '2021-12-01', 'guangdong');");
                        Assertions.assertEquals(2, materializedView.getVisiblePartitionNames().size());

                        sql("ALTER TABLE t2 DROP PARTITION p1");
                        ExecPlan execPlan = getExecPlan(taskRun);

                        Assertions.assertEquals(1, materializedView.getVisiblePartitionNames().size());
                        Assertions.assertNull(execPlan);
                    });
        });
    }
}
