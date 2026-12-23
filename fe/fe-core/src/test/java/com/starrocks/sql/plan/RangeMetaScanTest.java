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

import com.starrocks.catalog.OlapTable;
import com.starrocks.lake.LakeTablet;
import com.starrocks.planner.MetaScanNode;
import com.starrocks.planner.OlapScanNode;
import com.starrocks.planner.ScanNode;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.RunMode;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class RangeMetaScanTest {
    private static final String GROUPED = "select date_trunc('week', dt) as bucket, count(*) as n from events " +
            "where dt >= '2024-06-01' and dt < '2024-06-04' group by 1";
    private static ConnectContext context;

    @BeforeAll
    public static void beforeAll() throws Exception {
        UtFrameUtils.createMinStarRocksCluster(RunMode.SHARED_DATA);
        context = UtFrameUtils.createDefaultCtx();
        context.getSessionVariable().setEnableRangeDistribution(true);
        context.getSessionVariable().setEnableRewriteSimpleAggToMetaScan(true);
        StarRocksAssert starRocksAssert = new StarRocksAssert(context);
        starRocksAssert.withDatabase("range_meta").useDatabase("range_meta");
        starRocksAssert.withTable("create table events (id int not null, dt datetime not null, v int null) " +
                "duplicate key(id) partition by date_trunc('day', dt) " +
                "(start ('2024-06-01') end ('2024-06-05') every (interval 1 day))");
        OlapTable table = (OlapTable) starRocksAssert.getTable("range_meta", "events");
        assertTrue(table.isRangeDistribution());
        table.getPhysicalPartitions().forEach(partition -> {
            partition.updateVisibleVersion(2);
            partition.setDataVersion(2);
            // The row counts match the visible version, but a split may have estimated them.
            partition.getQueryableBaseIndex().getTablets().forEach(tablet -> ((LakeTablet) tablet).setRowCount(7, 2));
        });
    }

    private static ExecPlan plan(String sql) throws Exception {
        return UtFrameUtils.getPlanAndFragment(context, sql).second;
    }

    private static Set<String> metaFields(ScanNode scan) {
        assertInstanceOf(MetaScanNode.class, scan);
        return Set.copyOf(scan.treeToThrift().getNodes().get(0).getMeta_scan_node().getId_to_names().values());
    }

    @Test
    public void testCount() throws Exception {
        for (String counts : List.of("count(*)", "count(1)", "count(id)", "count(id), count(*), count(dt)")) {
            ExecPlan plan = plan("select " + counts + " from events");
            assertEquals(1, plan.getScanNodes().size());
            ScanNode scan = plan.getScanNodes().get(0);
            Set<String> fields = metaFields(scan);
            assertTrue(fields.stream().allMatch(field -> field.startsWith("rows_")), counts + " " + fields);
            assertEquals(4, scan.getScanRangeLocations(0).size());
            assertFalse(plan.getExplainString(TExplainLevel.NORMAL).contains("constant exprs"));
        }
        for (String sql : List.of("select count(v) from events", "select count(*) from events where id > 1")) {
            assertInstanceOf(OlapScanNode.class, plan(sql).getScanNodes().get(0), sql);
        }
    }

    @Test
    public void testCountReadsSelectedPartitions() throws Exception {
        for (String sql : List.of("select count(*) from events where dt >= '2024-06-02' and dt < '2024-06-03'",
                "select count(*) from events partition(p20240602)")) {
            ScanNode scan = plan(sql).getScanNodes().get(0);
            assertEquals(1, scan.getScanRangeLocations(0).size(), sql);
        }
        ExecPlan pruned = plan("select count(*) from events partition(p20240601) where dt >= '2024-06-02'");
        assertTrue(pruned.getScanNodes().stream().allMatch(scan -> scan.getScanRangeLocations(0).isEmpty()),
                () -> pruned.getExplainString(TExplainLevel.NORMAL));
    }

    @Test
    public void testTabletClauseReadsRows() throws Exception {
        long tablet = plan("select count(*) from events").getScanNodes().get(0).getScanRangeLocations(0).get(0)
                .getScan_range().getInternal_scan_range().getTablet_id();
        for (String aggregates : List.of("count(*)", "min(id)", "count(*), min(id)")) {
            String sql = "select " + aggregates + " from events tablet(" + tablet + ")";
            assertInstanceOf(OlapScanNode.class, plan(sql).getScanNodes().get(0), sql);
        }
    }

    @Test
    public void testSampleReadsRows() throws Exception {
        for (String aggregates : List.of("count(*)", "count(id)", "min(id)")) {
            String sql = "select " + aggregates + " from events sample('percent'='10')";
            assertInstanceOf(OlapScanNode.class, plan(sql).getScanNodes().get(0), sql);
        }
    }

    @Test
    public void testTimeGroupedCount() throws Exception {
        ExecPlan plan = plan(GROUPED);
        assertEquals(1, plan.getScanNodes().size());
        assertEquals(Set.of("min_dt", "rows_dt"), metaFields(plan.getScanNodes().get(0)));
        assertEquals(3, plan.getScanNodes().get(0).getScanRangeLocations(0).size());

        plan = plan(GROUPED.replace("< '2024-06-04'", "<= '2024-06-03 12:00:00'"));
        assertEquals(2, plan.getScanNodes().size());
        for (ScanNode scan : plan.getScanNodes()) {
            assertEquals(scan instanceof MetaScanNode ? 2 : 1, scan.getScanRangeLocations(0).size());
        }
    }
}
