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

package com.starrocks.sql.plan;

import com.starrocks.common.Pair;
import com.starrocks.planner.ScanNode;
import com.starrocks.planner.SlotDescriptor;
import com.starrocks.qe.SessionVariable;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.type.IntegerType;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.util.List;

public class HiveScanTest extends ConnectorPlanTestBase {
    @TempDir
    public static File temp;

    @BeforeAll
    public static void beforeClass() throws Exception {
        ConnectorPlanTestBase.doInit(newFolder(temp, "junit").toURI().toString());
        connectContext.changeCatalogDb("hive0.partitioned_db");
    }

    @Test
    public void testStatsSourceInExplain() throws Exception {
        // External (connector) scan nodes surface their StatsSource in `explain costs` / `explain verbose`.
        // The mocked hive metadata does not tag a source, so it renders as NONE here; the point is that
        // the line is emitted for the connector scan node.
        String hiveSql = "select * from hive0.tpch.region";
        String costPlan = getCostExplain(hiveSql);
        assertContains(costPlan, "HdfsScanNode");
        assertContains(costPlan, "stats source:");
        assertContains(getVerboseExplain(hiveSql), "stats source:");
        // OlapScanNode is intentionally excluded (its source is always ANALYZE and would churn plan
        // tests); that exclusion is covered by the OlapScan-based plan suites such as ExplainTest.
    }

    @Test
    public void testPruneColumnTest() throws Exception {
        connectContext.getSessionVariable().setEnableCountStarOptimization(true);
        String[] sqlString = {
                "select count(*) from lineitem_par",
                "select count(*) from lineitem_par where l_shipdate = '1998-01-01'"
        };
        boolean[] expected = {true, true};
        Assertions.assertEquals(sqlString.length, expected.length);
        for (int i = 0; i < sqlString.length; i++) {
            String sql = sqlString[i];
            ExecPlan plan = getExecPlan(sql);
            List<ScanNode> scanNodeList = plan.getScanNodes();
            Assertions.assertEquals(scanNodeList.get(0).getScanOptimizeOption().getCanUseAnyColumn(), expected[i]);
        }

        connectContext.getSessionVariable().setEnableCountStarOptimization(false);
        for (int i = 0; i < sqlString.length; i++) {
            String sql = sqlString[i];
            ExecPlan plan = getExecPlan(sql);
            List<ScanNode> scanNodeList = plan.getScanNodes();
            Assertions.assertEquals(scanNodeList.get(0).getScanOptimizeOption().getCanUseAnyColumn(), false);
        }
        connectContext.getSessionVariable().setEnableCountStarOptimization(true);
    }

    @Test
    public void testUseMinMaxOptTest() throws Exception {
        String[] sqlString = {
                "select min(id) from iceberg0.partitioned_db.t1", "true",
                "select min(id) from iceberg0.partitioned_db.t1 where date = '2020-01-01'", "true",
                "select max(id) from iceberg0.partitioned_db.t1 where date = '2020-01-01'", "true",
                "select count(id) from iceberg0.partitioned_db.t1 where date = '2020-01-01'", "false",
                "select min(id), date from iceberg0.partitioned_db.t1 group by date", "true",
                "select max(id), date from iceberg0.partitioned_db.t1 group by date", "true",
                "select max(id) as x, date from iceberg0.partitioned_db.t1 group by date having x > 10", "false",
                "select max(id) as x, date from iceberg0.partitioned_db.t1 group by date having date > '2020-01-01'", "true",
        };
        Assertions.assertTrue(sqlString.length % 2 == 0);
        for (int i = 0; i < sqlString.length; i += 2) {
            String sql = sqlString[i];
            boolean expexted = Boolean.valueOf(sqlString[i + 1]);
            ExecPlan plan = getExecPlan(sql);
            List<ScanNode> scanNodeList = plan.getScanNodes();
            Assertions.assertEquals(expexted, scanNodeList.get(0).getScanOptimizeOption().getCanUseMinMaxOpt());
        }
    }

    @Test
    public void testHiveRewriteSimpleAggToHdfsScan() throws Exception {
        connectContext.getSessionVariable().setEnableRewriteSimpleAggToHdfsScan(true);
        // positive cases.
        {
            String[] sqlString = {
                    "select count(*) + 1 from lineitem_par",
                    "select count(*) + 1 from lineitem_par where l_shipdate = '1998-01-01'",
                    "select count(*) + 1, l_shipdate from lineitem_par where l_shipdate = '1998-01-01' group by l_shipdate",
                    "select count(*) from lineitem_par",
                    "select count(*) from lineitem_par where l_shipdate = '1998-01-01'",
                    "select count(*), l_shipdate from lineitem_par where l_shipdate = '1998-01-01' group by l_shipdate",
                    "select count(*), l_shipdate from lineitem_par group by l_shipdate having l_shipdate > '1998-01-01'",
            };
            for (int i = 0; i < sqlString.length; i++) {
                String sql = sqlString[i];
                String plan = getFragmentPlan(sql);
                assertContains(plan, "___count___");
                assertContains(plan, "ifnull");
            }
        }
        // negative cases.
        {
            String[] sqlString = {
                    "select count(l_orderkey) from lineitem_par",
                    "select count(*) from lineitem_par where l_shipdate = '1998-01-01' and l_orderkey = 202",
                    "select count(*), count(l_orderkey), l_shipdate from lineitem_par where l_shipdate = '1998-01-01' group by " +
                            "l_shipdate",
                    "select count(*) as x, l_shipdate from lineitem_par group by l_shipdate having x > 10",
                    // a HAVING without any column, which cannot be pushed down to the scan
                    "select count(*), l_shipdate from lineitem_par group by l_shipdate having rand() < 0.5",
            };
            for (int i = 0; i < sqlString.length; i++) {
                String sql = sqlString[i];
                String plan = getFragmentPlan(sql);
                assertNotContains(plan, "___count___");
            }
        }
        // bad cases
        {
            String[] sqlString = {
                    "select distinct l_shipdate from lineitem_par",
                    "select count(distinct l_shipdate) from lineitem_par",
            };
            for (int i = 0; i < sqlString.length; i++) {
                String sql = sqlString[i];
                // just make sure it's not stuck.
                String plan = getFragmentPlan(sql);
                assertNotContains(plan, "___count___");
            }
        }

        // negative cases, because customer_union_view is a view.
        {
            String[] sqlString = {
                    "select l_shipdate, count(*) from hive0.tpch.customer_union_view where l_shipdate = '1998-01-02' group by 1",
                    "select count(*) from hive0.tpch.customer_union_view",
            };
            for (int i = 0; i < sqlString.length; i++) {
                String sql = sqlString[i];
                String plan = getFragmentPlan(sql);
                assertNotContains(plan, "___count___");
                assertNotContains(plan, "ifnull");
            }
        }
        connectContext.getSessionVariable().setEnableRewriteSimpleAggToHdfsScan(false);
    }

    @Test
    public void testCountPlaceholderSlotIsBigint() throws Exception {
        // With one-stage aggregation the scan ships ___count___ through an exchange before the sum,
        // so the receiver deserializes it by the scan slot type, which must match the BIGINT BE fills.
        SessionVariable sv = connectContext.getSessionVariable();
        int aggStage = sv.getNewPlannerAggStage();
        sv.setEnableRewriteSimpleAggToHdfsScan(true);
        sv.setNewPlanerAggStage(1);
        try {
            String[] sqlString = {
                    "select count(*) from lineitem_par",
                    "select count(*) from iceberg0.partitioned_db.t1",
            };
            for (String sql : sqlString) {
                ExecPlan plan = getExecPlan(sql);
                assertContains(plan.getExplainString(TExplainLevel.NORMAL), "___count___");
                ScanNode scanNode = plan.getScanNodes().get(0);
                SlotDescriptor countSlot = plan.getDescTbl().getTupleDesc(scanNode.getTupleIds().get(0))
                        .getSlots().stream()
                        .filter(slot -> slot.getColumn() != null && "___count___".equals(slot.getColumn().getName()))
                        .findFirst().orElseThrow();
                Assertions.assertEquals(IntegerType.BIGINT, countSlot.getType(), sql);
            }
        } finally {
            sv.setNewPlanerAggStage(aggStage);
            sv.setEnableRewriteSimpleAggToHdfsScan(false);
        }
    }

    @Test
    public void testIcebergRewriteSimpleAggToHdfsScan() throws Exception {
        connectContext.getSessionVariable().setEnableRewriteSimpleAggToHdfsScan(true);
        // positive cases.
        {
            String[] sqlString = {
                    "select count(*) + 1 from iceberg0.partitioned_db.t1",
                    "select count(*) + 1 from iceberg0.partitioned_db.t1 where date = '2020-01-01'",
                    "select count(*) + 1, date from iceberg0.partitioned_db.t1 where date = '2020-01-01' " +
                            "group by date",
                    "select count(*) from iceberg0.partitioned_db.t1",
                    "select count(*) from iceberg0.partitioned_db.t1 where date = '2020-01-01'",
                    "select count(*), date from iceberg0.partitioned_db.t1 where date = '2020-01-01' " +
                            "group by date",
                    "select count(*), date from iceberg0.partitioned_db.t1 group by date having date > '2020-01-01'",
            };
            for (int i = 0; i < sqlString.length; i++) {
                String sql = sqlString[i];
                String plan = getFragmentPlan(sql);
                assertContains(plan, "___count___");
                assertContains(plan, "ifnull");
            }
        }
        // negative cases.
        {
            String[] sqlString = {
                    "select count(id) from iceberg0.partitioned_db.t1",
                    "select count(*) from iceberg0.partitioned_db.t1 where date = '1998-01-01' and id =" +
                            " 202",
                    "select count(*), count(id), date from iceberg0.partitioned_db.t1 where date " +
                            "= '2020-01-01' group by " +
                            "date",
                    "select count(*) as x, date from iceberg0.partitioned_db.t1 group by date having x > 10",
            };
            for (int i = 0; i < sqlString.length; i++) {
                String sql = sqlString[i];
                String plan = getFragmentPlan(sql);
                assertNotContains(plan, "___count___");
            }
        }
        connectContext.getSessionVariable().setEnableRewriteSimpleAggToHdfsScan(false);
    }

    @Test
    public void testTwoKeyRollupSkipsUnprunedPartitionedScan() throws Exception {
        // PushDownAggregateGroupingSetsRule runs before external partition pruning; estimating an unpruned
        // partitioned hive scan would read every partition's statistics, so the rule keeps main's plan unestimated
        boolean previous = connectContext.getSessionVariable().isCboPushDownGroupingSet();
        connectContext.getSessionVariable().setCboPushDownGroupingSet(true);
        try {
            Pair<ExecPlan, String> planAndTrace = UtFrameUtils.getFragmentPlanWithTrace(connectContext,
                    "select l_returnflag, l_linestatus, count(*) from hive0.partitioned_db.lineitem_par " +
                            "group by rollup(l_returnflag, l_linestatus)", "Optimizer").second;
            String plan = planAndTrace.first.getExplainString(TExplainLevel.NORMAL);
            assertNotContains(plan, "MultiCastDataSinks");
            assertContains(plan, "repeat: repeat 2 lines");
            Assertions.assertTrue(planAndTrace.second.contains(
                    "scans a partitioned table before partition pruning"), planAndTrace.second);
        } finally {
            connectContext.getSessionVariable().setCboPushDownGroupingSet(previous);
        }
    }
}