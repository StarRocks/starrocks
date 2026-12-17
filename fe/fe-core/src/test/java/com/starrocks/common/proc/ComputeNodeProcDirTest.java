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

package com.starrocks.common.proc;

import com.google.common.collect.Lists;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.qe.VariableMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.NodeMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.system.Backend;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.warehouse.DefaultWarehouse;
import mockit.Expectations;
import mockit.Mocked;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

public class ComputeNodeProcDirTest {
    private ComputeNode b1;
    private ComputeNode b2;
    private final long tabletNumSharedData = 200;

    private final SystemInfoService systemInfoService = new SystemInfoService();

    @Mocked
    private GlobalStateMgr globalStateMgr;
    @Mocked
    private StarOSAgent starOsAgent;
    @Mocked
    private NodeMgr nodeMgr;
    @Mocked
    private RunMode runMode;

    private final VariableMgr variableMgr = new VariableMgr();

    @BeforeEach
    public void setUp() {
        b1 = new ComputeNode(1000, "host1", 10000);
        b1.updateOnce(10001, 10003, 10005);
        b2 = new Backend(1001, "host2", 20000);
        b2.updateOnce(20001, 20003, 20005);
        systemInfoService.addComputeNode(b1);
        systemInfoService.addComputeNode(b2);

        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                minTimes = 0;
                result = globalStateMgr;

                starOsAgent.getWorkerTabletNum(anyString);
                minTimes = 0;
                result = tabletNumSharedData;
            }
        };

        new Expectations(globalStateMgr) {
            {
                globalStateMgr.getNodeMgr();
                minTimes = 0;
                result = nodeMgr;

                globalStateMgr.getStarOSAgent();
                minTimes = 0;
                result = starOsAgent;

                globalStateMgr.getVariableMgr();
                minTimes = 0;
                result = variableMgr;
            }
        };

        new Expectations(nodeMgr) {
            {
                nodeMgr.getClusterInfo();
                minTimes = 0;
                result = systemInfoService;
            }
        };

    }

    @AfterEach
    public void tearDown() {
        // systemInfoService = null;
    }

    private int getTabletNumColumnIndex(List<String> names) {
        for (int i = 0; i < names.size(); ++i) {
            if ("TabletNum".equals(names.get(i))) {
                return i;
            }
        }
        return -1;
    }

    @Test
    public void testFetchResultSharedNothing() throws AnalysisException {
        new Expectations() {
            {
                RunMode.isSharedDataMode();
                minTimes = 0;
                result = false;
            }
        };

        ComputeNodeProcDir dir = new ComputeNodeProcDir(systemInfoService);
        ProcResult result = dir.fetchResult();
        Assertions.assertNotNull(result);
        Assertions.assertTrue(result instanceof BaseProcResult);
        int columnIndex = getTabletNumColumnIndex(result.getColumnNames());
        // no "TabletNum" column in shared-nothing mode
        Assertions.assertEquals(-1, columnIndex);
    }

    @Test
    public void testFetchResultSharedData(@Mocked WarehouseManager warehouseManager) throws AnalysisException {
        new Expectations() {
            {
                RunMode.isSharedDataMode();
                minTimes = 1;
                result = true;

                globalStateMgr.getWarehouseMgr();
                minTimes = 0;
                result = warehouseManager;

                warehouseManager.getWarehouse(anyLong);
                minTimes = 0;
                result = new DefaultWarehouse(WarehouseManager.DEFAULT_WAREHOUSE_ID,
                        WarehouseManager.DEFAULT_WAREHOUSE_NAME);
            }
        };

        ComputeNodeProcDir dir = new ComputeNodeProcDir(systemInfoService);
        ProcResult result = dir.fetchResult();
        Assertions.assertNotNull(result);
        Assertions.assertTrue(result instanceof BaseProcResult);
        int columnIndex = getTabletNumColumnIndex(result.getColumnNames());
        Assertions.assertTrue(columnIndex >= 0);
        for (List<String> row : result.getRows()) {
            Assertions.assertEquals(String.valueOf(tabletNumSharedData), row.get(columnIndex));
        }
    }

    @Test
    public void testWarehouse(@Mocked WarehouseManager warehouseManager) throws AnalysisException {
        new Expectations() {
            {
                systemInfoService.getComputeNodeIds(anyBoolean);
                result = Lists.newArrayList(1000L, 1001L);
            }
        };

        new Expectations() {
            {
                RunMode.isSharedDataMode();
                minTimes = 0;
                result = true;

                globalStateMgr.getWarehouseMgr();
                minTimes = 0;
                result = warehouseManager;

                warehouseManager.getWarehouse(anyLong);
                minTimes = 0;
                result = new DefaultWarehouse(WarehouseManager.DEFAULT_WAREHOUSE_ID,
                        WarehouseManager.DEFAULT_WAREHOUSE_NAME);
            }
        };

        ComputeNodeProcDir dir = new ComputeNodeProcDir(systemInfoService);
        Assertions.assertDoesNotThrow(dir::fetchResult);
    }

    // [Part B] SHOW COMPUTE NODES in shared-data ends with the decommission status and what the node still runs.
    @Test
    public void testFetchResultSharedDataDecommissionColumns(@Mocked WarehouseManager warehouseManager)
            throws AnalysisException {
        new Expectations() {
            {
                RunMode.isSharedDataMode();
                minTimes = 1;
                result = true;

                globalStateMgr.getWarehouseMgr();
                minTimes = 0;
                result = warehouseManager;

                warehouseManager.getWarehouse(anyLong);
                minTimes = 0;
                result = new DefaultWarehouse(WarehouseManager.DEFAULT_WAREHOUSE_ID,
                        WarehouseManager.DEFAULT_WAREHOUSE_NAME);
            }
        };

        ComputeNode b3 = new ComputeNode(1002, "host3", 30000);
        b3.updateOnce(30001, 30003, 30005);
        systemInfoService.addComputeNode(b3);

        ComputeNode b4 = new ComputeNode(1003, "host4", 40000);
        b4.updateOnce(40001, 40003, 40005);
        systemInfoService.addComputeNode(b4);

        // b1: never decommissioned, never reported -> NOT_DECOMMISSIONED, N/A
        // b2: decommissioned, tablets not handed over and still has work -> DRAINING with the reported numbers
        b2.setStarletPort(20007);
        b2.setDecommissioned(true);
        b2.updateHandoverProgress(b2.beginHandoverRefresh(1000, 0), 12, 3, "no other worker");
        b2.updateRemainingWork(3, 2, 1);
        // b3: decommissioned, tablets handed over, two idle reports -> DRAINED
        b3.setStarletPort(30007);
        b3.setDecommissioned(true);
        b3.updateHandoverProgress(b3.beginHandoverRefresh(1000, 0), 0, 0, "");
        b3.updateRemainingWork(0, 0, 0);
        b3.updateRemainingWork(0, 0, 0);
        // b4: decommissioned, idle, the handover progress is not known -> DRAINING, N/A
        b4.setStarletPort(40007);
        b4.setDecommissioned(true);
        b4.updateRemainingWork(0, 0, 0);
        b4.updateRemainingWork(0, 0, 0);

        // b5: as b2, but decommissioned for longer than the limit -> DRAIN_TIMEOUT, the numbers are still shown
        ComputeNode b5 = new ComputeNode(1004, "host5", 50000);
        b5.updateOnce(50001, 50003, 50005);
        systemInfoService.addComputeNode(b5);
        long nowMs = System.currentTimeMillis();
        b2.setDecommissionStartTimeMs(nowMs - 10_000);
        b3.setDecommissionStartTimeMs(nowMs - 200_000);
        b5.setStarletPort(50007);
        b5.setDecommissioned(true);
        b5.setDecommissionStartTimeMs(nowMs - 200_000);
        b5.updateHandoverProgress(b5.beginHandoverRefresh(1000, 0), 7, 1, "");
        b5.updateRemainingWork(3, 2, 1);

        Config.decommission_max_drain_time_sec = 100;
        ProcResult result;
        try {
            result = new ComputeNodeProcDir(systemInfoService).fetchResult();
        } finally {
            Config.decommission_max_drain_time_sec = 0;
        }
        List<String> names = result.getColumnNames();
        int numColumns = names.size();
        Assertions.assertEquals(Lists.newArrayList("TabletNum", "DecommissionStatus", "NumRunningLoads",
                        "NumRunningBackgroundTasks", "NumUnfetchedQueryResults", "NumPendingTablets",
                        "DrainBlockedReason", "DecommissionStartTime"),
                names.subList(numColumns - 8, numColumns));
        Assertions.assertEquals(5, result.getRows().size());

        int idIndex = names.indexOf("ComputeNodeId");
        Assertions.assertTrue(idIndex >= 0);
        for (List<String> row : result.getRows()) {
            // every row has a value for every column
            Assertions.assertEquals(numColumns, row.size());
            List<String> tail = row.subList(numColumns - 7, numColumns - 1);
            String startTime = row.get(numColumns - 1);
            switch (row.get(idIndex)) {
                case "1000":
                    Assertions.assertEquals(
                            Lists.newArrayList("NOT_DECOMMISSIONED", "N/A", "N/A", "N/A", "N/A", ""), tail);
                    Assertions.assertEquals("N/A", startTime);
                    break;
                case "1001":
                    Assertions.assertEquals(
                            Lists.newArrayList("DRAINING", "3", "2", "1", "12", "no other worker"), tail);
                    Assertions.assertEquals(TimeUtils.longToTimeString(nowMs - 10_000), startTime);
                    break;
                case "1002":
                    // drained, though for longer than the limit
                    Assertions.assertEquals(Lists.newArrayList("DRAINED", "0", "0", "0", "0", ""), tail);
                    Assertions.assertEquals(TimeUtils.longToTimeString(nowMs - 200_000), startTime);
                    break;
                case "1003":
                    Assertions.assertEquals(Lists.newArrayList("DRAINING", "0", "0", "0", "N/A", ""), tail);
                    // no recorded start time: the time its drain was first looked at
                    Assertions.assertNotEquals("N/A", startTime);
                    break;
                case "1004":
                    Assertions.assertEquals(Lists.newArrayList("DRAIN_TIMEOUT", "3", "2", "1", "7", ""), tail);
                    Assertions.assertEquals(TimeUtils.longToTimeString(nowMs - 200_000), startTime);
                    break;
                default:
                    Assertions.fail("unexpected node " + row.get(idIndex));
            }
        }
    }

    // [Part B] The decommission columns exist only in shared-data.
    @Test
    public void testNoDecommissionColumnsInSharedNothing() throws AnalysisException {
        new Expectations() {
            {
                RunMode.isSharedDataMode();
                minTimes = 0;
                result = false;
            }
        };

        ProcResult result = new ComputeNodeProcDir(systemInfoService).fetchResult();
        for (String name : Lists.newArrayList("DecommissionStatus", "NumRunningLoads", "NumRunningBackgroundTasks",
                "NumUnfetchedQueryResults", "NumPendingTablets", "DrainBlockedReason", "DecommissionStartTime")) {
            Assertions.assertFalse(result.getColumnNames().contains(name), name);
        }
        for (List<String> row : result.getRows()) {
            Assertions.assertEquals(result.getColumnNames().size(), row.size());
        }
    }
}
