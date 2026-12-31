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

import com.google.common.collect.ImmutableList;
import com.starrocks.common.Config;
import com.starrocks.common.FeConstants;
import com.starrocks.planner.DescriptorTable;
import com.starrocks.planner.OlapScanNode;
import com.starrocks.planner.TupleDescriptor;
import com.starrocks.qe.DefaultCoordinator;
import com.starrocks.qe.scheduler.NonRecoverableException;
import com.starrocks.qe.scheduler.dag.ExecutionFragment;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.thrift.TInternalScanRange;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TResultSinkType;
import com.starrocks.thrift.TScanRange;
import com.starrocks.thrift.TScanRangeLocation;
import com.starrocks.thrift.TScanRangeLocations;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.utframe.UtFrameUtils;
import com.starrocks.warehouse.cngroup.CRAcquireContext;
import com.starrocks.warehouse.cngroup.ComputeResource;
import mockit.Mock;
import mockit.MockUp;
import org.jetbrains.annotations.NotNull;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class ShortCircuitTest extends PlanTestBase {

    private static boolean OLD_VALUE;

    @Test
    public void testShortCircuit() throws Exception {
        connectContext.getSessionVariable().setEnableShortCircuit(true);
        connectContext.getSessionVariable().setPreferComputeNode(true);
        connectContext.getSessionVariable().setCboUseDBLock(true);
        OLD_VALUE = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = true;

        // project support short circuit
        String sql = "select pk1 || v3 from tprimary1 where pk1=20";
        String planFragment = getFragmentPlan(sql);
        Assertions.assertTrue(planFragment.contains("Short Circuit Scan: true"));

        // boolean filter
        sql = "select pk1 || v3 from tprimary_bool where pk1=20 and pk2=false";
        planFragment = getFragmentPlan(sql);
        Assertions.assertTrue(planFragment.contains("Short Circuit Scan: true"));

        // boolean filter
        sql = "select pk1 || v3 from tprimary_bool where pk1=33 and pk2=true";
        planFragment = getFragmentPlan(sql);
        assertCContains(planFragment, "Short Circuit Scan: true", "tabletRatio=1/3");

        sql = "select pk1 || v3 from tprimary_bool where pk1=33 and pk2";
        planFragment = getFragmentPlan(sql);
        assertCContains(planFragment, "Short Circuit Scan: true", "tabletRatio=1/3");

        //  support short circuit
        sql = "select * from tprimary1 where pk1 in (20)";
        planFragment = getFragmentPlan(sql);
        Assertions.assertTrue(planFragment.contains("Short Circuit Scan: true"));

        //  support limit short circuit
        sql = "select * from tprimary1 where pk1 in (20) limit 10";
        planFragment = getFragmentPlan(sql);
        Assertions.assertTrue(planFragment.contains("Short Circuit Scan: true"));

        //  support limit short circuit
        sql = "select * from tprimary1 where pk1 in (20, 30) limit 10";
        planFragment = getFragmentPlan(sql);
        Assertions.assertTrue(planFragment.contains("Short Circuit Scan: true"));

        sql = "select * from tprimary1 where pk1 in (20, 30) limit 2";
        planFragment = getFragmentPlan(sql);
        Assertions.assertTrue(planFragment.contains("Short Circuit Scan: true"));

        // the short-circuit plan drops the limit operator, so a limit that can cut rows must not take it
        sql = "select * from tprimary1 where pk1 in (20, 30, 40) limit 2";
        planFragment = getFragmentPlan(sql);
        Assertions.assertFalse(planFragment.contains("Short Circuit Scan: true"), planFragment);
        assertContains(planFragment, "limit: 2");

        sql = "select * from tprimary1 where pk1 = 20 limit 1 offset 1";
        planFragment = getFragmentPlan(sql);
        Assertions.assertFalse(planFragment.contains("Short Circuit Scan: true"), planFragment);
        assertContains(planFragment, "offset: 1");

        sql = "select * from tprimary1 where pk1 in (20, 30) limit 5 offset 1";
        planFragment = getFragmentPlan(sql);
        Assertions.assertFalse(planFragment.contains("Short Circuit Scan: true"), planFragment);
        assertContains(planFragment, "offset: 1");

        sql = "select * from tprimary1 where pk1 = 20 limit 0";
        planFragment = getFragmentPlan(sql);
        Assertions.assertFalse(planFragment.contains("Short Circuit Scan: true"), planFragment);

        // complex convert for short circuit
        sql = "select * from tprimary_bool where pk1 = 1 and pk2 = true " +
                "and pk1 =(select pk1 from tprimary_bool where pk1 = 2 and pk2 = true) ";
        planFragment = getFragmentPlan(sql);
        Assertions.assertFalse(planFragment.contains("Short Circuit Scan: true"));
    }

    @Test
    public void testShortCircuitDoesNotPushDownHeavyExprs() throws Exception {
        // The point lookup only fetches table columns, so an expression hoisted into the scan node is evaluated by
        // nobody and the project above fails on its missing slot.
        // regexp_extract is used twice, so it becomes a common sub expression, which is hoisted as well
        String sql = "select regexp_replace(v3, 'a', 'b'), concat(regexp_extract(v3, '(a)', 1), 'x'), " +
                "concat(regexp_extract(v3, '(a)', 1), 'y') from tprimary1 where pk1 = 20";
        boolean oldShortCircuit = connectContext.getSessionVariable().isEnableShortCircuit();
        boolean oldUnitTest = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = true;
        try {
            for (boolean shortCircuit : new boolean[] {true, false}) {
                connectContext.getSessionVariable().setEnableShortCircuit(shortCircuit);
                ExecPlan plan = getExecPlan(sql);
                Assertions.assertEquals(shortCircuit, plan.isShortCircuit());
                OlapScanNode scan = (OlapScanNode) plan.getScanNodes().get(0);
                Assertions.assertEquals(shortCircuit, scan.getHeavyExprs().isEmpty());
            }
        } finally {
            connectContext.getSessionVariable().setEnableShortCircuit(oldShortCircuit);
            FeConstants.runningUnitTest = oldUnitTest;
        }
    }

    @Test
    public void testShortCircuitDeduplicatesRepeatedInLiterals() throws Exception {
        // An IN list is set membership, so a value repeated in it must still select the row once.
        // Each literal becomes a key tuple for the point lookup, and the lookup returns a row per
        // tuple, so without dedup `pk1 in (20, 20)` returned the row twice under
        // enable_short_circuit while count(*) over the same predicate returned one.
        boolean oldShortCircuit = connectContext.getSessionVariable().isEnableShortCircuit();
        boolean oldUnitTest = FeConstants.runningUnitTest;
        connectContext.getSessionVariable().setEnableShortCircuit(true);
        FeConstants.runningUnitTest = true;
        try {
            assertKeyTupleCount("select * from tprimary1 where pk1 in (20, 20)", 1);
            assertKeyTupleCount("select * from tprimary1 where pk1 in (20, 20, 20)", 1);
            // distinct keys must still produce one tuple each
            assertKeyTupleCount("select * from tprimary1 where pk1 in (20, 30)", 2);
            assertKeyTupleCount("select * from tprimary1 where pk1 in (20, 30, 20)", 2);
            assertKeyTupleCount("select * from tprimary1 where pk1 in (20)", 1);
            // a composite key dedups per column before the tuples are crossed
            assertKeyTupleCount("select * from tprimary_bool where pk1 in (33, 33) and pk2 = true", 1);
        } finally {
            connectContext.getSessionVariable().setEnableShortCircuit(oldShortCircuit);
            FeConstants.runningUnitTest = oldUnitTest;
        }
    }

    @Test
    public void testShortCircuitKeepsDatetimeKeysThatDifferBelowDoublePrecision() throws Exception {
        // A DATETIME key column stores microseconds, and two values a microsecond apart are two
        // rows. The dedup above must not merge them: merging would drop a key tuple and silently
        // lose a row, which is worse than the duplicate this dedup fixes.
        starRocksAssert.withTable("CREATE TABLE `tprimary_dt` (\n" +
                "  `pk1` datetime NOT NULL COMMENT \"\",\n" +
                "  `v1` int NOT NULL\n" +
                ") ENGINE=OLAP\n" +
                "PRIMARY KEY(`pk1`)\n" +
                "DISTRIBUTED BY HASH(`pk1`) BUCKETS 1\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        boolean oldShortCircuit = connectContext.getSessionVariable().isEnableShortCircuit();
        boolean oldUnitTest = FeConstants.runningUnitTest;
        connectContext.getSessionVariable().setEnableShortCircuit(true);
        FeConstants.runningUnitTest = true;
        try {
            assertKeyTupleCount("select * from tprimary_dt where pk1 in " +
                    "('2025-01-01 00:00:00.000001', '2025-01-01 00:00:00.000002')", 2);
            // and so are two values a millisecond apart
            assertKeyTupleCount("select * from tprimary_dt where pk1 in " +
                    "('2025-01-01 00:00:00.001000', '2025-01-01 00:00:00.002000')", 2);
            // the same instant written twice is still one key
            assertKeyTupleCount("select * from tprimary_dt where pk1 in " +
                    "('2025-01-01 00:00:00.000001', '2025-01-01 00:00:00.000001')", 1);
            // and so is a whole second written two ways
            assertKeyTupleCount("select * from tprimary_dt where pk1 in " +
                    "('2025-01-01 00:00:00', '2025-01-01 00:00:00.000000')", 1);
        } finally {
            connectContext.getSessionVariable().setEnableShortCircuit(oldShortCircuit);
            FeConstants.runningUnitTest = oldUnitTest;
            starRocksAssert.dropTable("tprimary_dt");
        }
    }

    @Test
    public void testShortCircuitKeepsVarcharKeysThatDifferAfterNul() throws Exception {
        // 'a', 'a\0' and 'a\0b' are three distinct VARCHAR keys. StringLiteral.compareLiteral compares
        // VARCHAR byte for byte, NUL included, so the dedup keeps all of them; merging them would drop
        // a key tuple and silently lose a row.
        starRocksAssert.withTable("CREATE TABLE `tprimary_vc` (\n" +
                "  `pk1` varchar(20) NOT NULL COMMENT \"\",\n" +
                "  `v1` int NOT NULL\n" +
                ") ENGINE=OLAP\n" +
                "PRIMARY KEY(`pk1`)\n" +
                "DISTRIBUTED BY HASH(`pk1`) BUCKETS 1\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        boolean oldShortCircuit = connectContext.getSessionVariable().isEnableShortCircuit();
        boolean oldUnitTest = FeConstants.runningUnitTest;
        connectContext.getSessionVariable().setEnableShortCircuit(true);
        FeConstants.runningUnitTest = true;
        try {
            assertKeyTupleCount("select * from tprimary_vc where pk1 in ('a', 'a\\0b')", 2);
            assertKeyTupleCount("select * from tprimary_vc where pk1 in ('a', 'a\\0')", 2);
            assertKeyTupleCount("select * from tprimary_vc where pk1 in ('a\\0b', 'a\\0c')", 2);
            // the same value written twice is still one key
            assertKeyTupleCount("select * from tprimary_vc where pk1 in ('a\\0b', 'a\\0b')", 1);
        } finally {
            connectContext.getSessionVariable().setEnableShortCircuit(oldShortCircuit);
            FeConstants.runningUnitTest = oldUnitTest;
            starRocksAssert.dropTable("tprimary_vc");
        }
    }

    @Test
    public void testShortCircuitByResultSink() throws Exception {
        boolean oldShortCircuit = connectContext.getSessionVariable().isEnableShortCircuit();
        boolean oldUseDBLock = connectContext.getSessionVariable().isCboUseDBLock();
        connectContext.getSessionVariable().setEnableShortCircuit(true);
        try {
            // the two values take the two planning paths: under the lock, and off a snapshot with retry
            for (boolean useDBLock : new boolean[] {true, false}) {
                connectContext.getSessionVariable().setCboUseDBLock(useDBLock);
                Assertions.assertTrue(isShortCircuit(TResultSinkType.MYSQL_PROTOCAL));
                Assertions.assertTrue(isShortCircuit(TResultSinkType.HTTP_PROTOCAL));
                Assertions.assertTrue(isShortCircuit(TResultSinkType.STATISTIC));
                Assertions.assertTrue(isShortCircuit(TResultSinkType.VARIABLE));
                Assertions.assertTrue(isShortCircuit(TResultSinkType.CUSTOMIZED));
                Assertions.assertFalse(isShortCircuit(TResultSinkType.ARROW_FLIGHT_PROTOCAL));
                Assertions.assertFalse(isShortCircuit(TResultSinkType.FILE));
            }
        } finally {
            connectContext.getSessionVariable().setEnableShortCircuit(oldShortCircuit);
            connectContext.getSessionVariable().setCboUseDBLock(oldUseDBLock);
        }
    }

    private static boolean isShortCircuit(TResultSinkType sinkType) {
        StatementBase stmt = SqlParser.parseOneWithStarRocksDialect("select * from tprimary1 where pk1 in (20, 30)",
                connectContext.getSessionVariable());
        return StatementPlanner.plan(stmt, connectContext, sinkType).isShortCircuit();
    }

    private void assertKeyTupleCount(String sql, int expected) throws Exception {
        ExecPlan plan = getExecPlan(sql);
        OlapScanNode scan = (OlapScanNode) plan.getScanNodes().stream()
                .filter(node -> node instanceof OlapScanNode)
                .findFirst()
                .orElseThrow(() -> new AssertionError("no OlapScanNode for: " + sql));
        Assertions.assertEquals(expected, scan.getRowStoreKeyLiterals().size(),
                "wrong number of point-lookup key tuples for: " + sql);
    }

    @Test
    public void testShortCircuitForShareData() throws Exception {
        new MockUp<WarehouseManager>() {
            @Mock
            public ComputeResource acquireComputeResource(CRAcquireContext acquireContext) {
                return WarehouseManager.DEFAULT_RESOURCE;
            }
        };

        OLD_VALUE = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = false;

        {
            String sql = "select /*+SET_VAR(enable_short_circuit=true)*/ pk1 || v3 from tprimary1 where pk1=20";
            String planFragment = getFragmentPlan(sql);
            Assertions.assertTrue(planFragment.contains("Short Circuit Scan: true"));
        }

        Config.run_mode = RunMode.SHARED_DATA.getName();
        RunMode.detectRunMode();
        try {
            String sql = "select /*+SET_VAR(enable_short_circuit=true)*/ pk1 || v3 from tprimary1 where pk1=20";
            String planFragment = getFragmentPlan(sql);
            Assertions.assertFalse(planFragment.contains("Short Circuit Scan: true"));
        } finally {
            Config.run_mode = RunMode.SHARED_NOTHING.getName();
            RunMode.detectRunMode();
        }
    }

    @Test
    public void testShortCircuitExec() throws Exception {
        // support short circuit read
        String sql = "select * from tprimary where pk=20";
        connectContext.setExecutionId(new TUniqueId(0x33, 0x0));
        ExecPlan execPlan = UtFrameUtils.getPlanAndFragment(connectContext, sql).second;
        TScanRangeLocations scanRangeLocations = gettScanRangeLocations(10001);

        DescriptorTable desc = new DescriptorTable();
        TupleDescriptor tupleDescriptor = desc.createTupleDescriptor();
        tupleDescriptor.setTable(getTable("tprimary"));

        OlapScanNode scanNode = OlapScanNode.createOlapScanNodeByLocation(execPlan.getNextNodeId(), tupleDescriptor,
                "OlapScanNodeForShortCircuit", ImmutableList.of(scanRangeLocations),
                WarehouseManager.DEFAULT_RESOURCE);
        List<Long> selectPartitionIds = ImmutableList.of(1L);
        scanNode.setSelectedPartitionIds(selectPartitionIds);

        DefaultCoordinator coord = new DefaultCoordinator.Factory().createQueryScheduler(connectContext,
                execPlan.getFragments(), ImmutableList.of(scanNode), execPlan.getDescTbl().toThrift(), execPlan);
        coord.exec();

        ExecutionFragment execFragment = coord.getExecutionDAG().getRootFragment();
        Assertions.assertTrue(execFragment.getPlanFragment().isShortCircuit());
    }

    @Test
    public void testNoAliveBackend() throws Exception {
        String sql = "select * from tprimary where pk=20";
        connectContext.setExecutionId(new TUniqueId(0x33, 0x0));
        ExecPlan execPlan = UtFrameUtils.getPlanAndFragment(connectContext, sql).second;
        TScanRangeLocations scanRangeLocations = gettScanRangeLocations(99999); // non-existent backend id

        DescriptorTable desc = new DescriptorTable();
        TupleDescriptor tupleDescriptor = desc.createTupleDescriptor();
        tupleDescriptor.setTable(getTable("tprimary"));

        OlapScanNode scanNode = OlapScanNode.createOlapScanNodeByLocation(execPlan.getNextNodeId(), tupleDescriptor,
                "OlapScanNodeForShortCircuit", ImmutableList.of(scanRangeLocations),
                WarehouseManager.DEFAULT_RESOURCE);
        List<Long> selectPartitionIds = ImmutableList.of(1L);
        scanNode.setSelectedPartitionIds(selectPartitionIds);

        DefaultCoordinator coord = new DefaultCoordinator.Factory().createQueryScheduler(connectContext,
                execPlan.getFragments(), ImmutableList.of(scanNode), execPlan.getDescTbl().toThrift(), execPlan);
        assertThatThrownBy(coord::exec)
                .isInstanceOf(NonRecoverableException.class)
                .hasMessageContaining("No alive backend for short-circuit query. " +
                        "Backend node not found. Check if any backend node is down.backend:");
    }

    @NotNull
    private static TScanRangeLocations gettScanRangeLocations(long backendId) {
        TScanRangeLocations scanRangeLocations = new TScanRangeLocations();
        TScanRange scanRange = new TScanRange();
        TInternalScanRange internalScanRange = new TInternalScanRange();
        TScanRangeLocation scanRangeLocation = new TScanRangeLocation();
        internalScanRange.setTablet_id(11L);
        internalScanRange.setVersion("version_1");
        internalScanRange.setHosts(ImmutableList.of(new TNetworkAddress("127.0.0.1", 8060)));
        scanRangeLocation.setBackend_id(backendId);
        scanRange.setInternal_scan_range(internalScanRange);
        scanRangeLocations.setScan_range(scanRange);
        scanRangeLocations.setLocations(Arrays.asList(scanRangeLocation));
        return scanRangeLocations;
    }

    @Test
    public void testShortCircuitPruneEmpty() throws Exception {
        // support short circuit read
        String sql = "select * from tprimary where pk=20";
        connectContext.setExecutionId(new TUniqueId(0x33, 0x0));
        ExecPlan execPlan = UtFrameUtils.getPlanAndFragment(connectContext, sql).second;
        TScanRangeLocations scanRangeLocations = gettScanRangeLocations(10001);

        DescriptorTable desc = new DescriptorTable();
        TupleDescriptor tupleDescriptor = desc.createTupleDescriptor();
        tupleDescriptor.setTable(getTable("tprimary"));

        OlapScanNode scanNode = OlapScanNode.createOlapScanNodeByLocation(execPlan.getNextNodeId(), tupleDescriptor,
                "OlapScanNodeForShortCircuit", ImmutableList.of(scanRangeLocations),
                WarehouseManager.DEFAULT_RESOURCE);

        DefaultCoordinator coord = new DefaultCoordinator.Factory().createQueryScheduler(connectContext,
                execPlan.getFragments(), ImmutableList.of(scanNode), execPlan.getDescTbl().toThrift(), execPlan);
        coord.exec();
        Assertions.assertTrue(coord.getNext().isEos());
    }

    @AfterAll
    public static void afterClass() {
        FeConstants.runningUnitTest = OLD_VALUE;
    }

}
