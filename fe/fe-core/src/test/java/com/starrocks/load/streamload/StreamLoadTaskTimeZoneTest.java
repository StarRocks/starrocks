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

package com.starrocks.load.streamload;

import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.common.StarRocksException;
import com.starrocks.planner.ScanNode;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.DefaultCoordinator;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.scheduler.dag.JobSpec;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.LoadPlanner;
import com.starrocks.thrift.TExpr;
import com.starrocks.thrift.TExprNode;
import com.starrocks.thrift.TQueryGlobals;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.HttpHeaders;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.temporal.ChronoUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * A transaction stream load with channels ({@code channel_id} / {@code channel_num}) is planned on the FE by
 * {@link StreamLoadTask}, which builds its own session. The {@code timezone} of the request must still reach the query
 * globals the compute nodes run the load with, or from_unixtime() and now() use another time zone, and the session the
 * planner computes DEFAULT CURRENT_TIMESTAMP in.
 */
public class StreamLoadTaskTimeZoneTest {
    private static final String DB_NAME = "test_txn_stream_load_time_zone";
    private static final String STOPPED = "stopped before execution";

    // The query globals of the last load planned, as the coordinator would send them to the compute nodes.
    private static final AtomicReference<TQueryGlobals> QUERY_GLOBALS = new AtomicReference<>();
    // The value the last load planned computed for DEFAULT CURRENT_TIMESTAMP of ts, null when it reads ts.
    private static final AtomicReference<LocalDateTime> PLANNED_DEFAULT = new AtomicReference<>();
    // The start time of the session the last load was planned in, which DEFAULT CURRENT_TIMESTAMP is computed from.
    private static final AtomicLong PLAN_START_TIME_MS = new AtomicLong();

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        ConnectContext connectContext = UtFrameUtils.createDefaultCtx();
        new StarRocksAssert(connectContext).withDatabase(DB_NAME).useDatabase(DB_NAME)
                .withTable("CREATE TABLE t (k INT NOT NULL, v INT, ts DATETIME DEFAULT CURRENT_TIMESTAMP) "
                        + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        // Build the job spec from the planned load the way DefaultCoordinator.Factory does, then stop the load before
        // it reaches a backend.
        new MockUp<DefaultCoordinator.Factory>() {
            @Mock
            public DefaultCoordinator createStreamLoadScheduler(LoadPlanner loadPlanner) throws StarRocksException {
                QUERY_GLOBALS.set(JobSpec.Factory.fromStreamLoadJobSpec(loadPlanner).getQueryGlobals());
                PLANNED_DEFAULT.set(getPlannedDefaultValue(loadPlanner, "ts"));
                PLAN_START_TIME_MS.set(loadPlanner.getContext().getStartTime());
                throw new StarRocksException(STOPPED);
            }
        };
    }

    @Test
    public void testTimezoneReachesQueryGlobals() throws Exception {
        // The task's session starts from the global time_zone, which must not win over the request's.
        SessionVariable globalDefault = GlobalStateMgr.getCurrentState().getVariableMgr().getDefaultSessionVariable();
        String saved = globalDefault.getTimeZone();
        globalDefault.setTimeZone("Europe/Berlin");
        try {
            Assertions.assertEquals("America/Los_Angeles", planAndGetQueryGlobals("America/Los_Angeles").getTime_zone());
            Assertions.assertEquals("UTC", planAndGetQueryGlobals("UTC").getTime_zone());
            Assertions.assertEquals("+05:30", planAndGetQueryGlobals("+5:30").getTime_zone());
            // Stream Load accepts the CST alias, which stands for Asia/Shanghai.
            Assertions.assertEquals("Asia/Shanghai", planAndGetQueryGlobals("CST").getTime_zone());
        } finally {
            globalDefault.setTimeZone(saved);
        }
    }

    @Test
    public void testNoTimezoneKeepsGlobalTimeZone() throws Exception {
        // A request without timezone keeps the global time_zone, as these loads have done since StarRocks 3.2.
        SessionVariable globalDefault = GlobalStateMgr.getCurrentState().getVariableMgr().getDefaultSessionVariable();
        String saved = globalDefault.getTimeZone();
        globalDefault.setTimeZone("Europe/Berlin");
        try {
            Assertions.assertEquals("Europe/Berlin", planAndGetQueryGlobals(null).getTime_zone());
        } finally {
            globalDefault.setTimeZone(saved);
        }
    }

    @Test
    public void testTimezoneReachesDefaultCurrentTimestamp() throws Exception {
        // The planner computes DEFAULT CURRENT_TIMESTAMP of a column the load leaves out as a constant, in the session
        // time zone bound while it plans, so the request's timezone must be set before planning.
        SessionVariable globalDefault = GlobalStateMgr.getCurrentState().getVariableMgr().getDefaultSessionVariable();
        String saved = globalDefault.getTimeZone();
        globalDefault.setTimeZone("Europe/Berlin");
        try {
            plan("America/Los_Angeles", "k,v");
            assertPlannedDefaultIsPlanStartTimeIn("America/Los_Angeles");
            plan(null, "k,v");
            assertPlannedDefaultIsPlanStartTimeIn("Europe/Berlin");
        } finally {
            globalDefault.setTimeZone(saved);
        }
    }

    /**
     * Plans a transaction stream load whose request sets {@code timezone} to the given value (null: not set) and
     * returns the query globals the compute nodes would execute it with.
     */
    private static TQueryGlobals planAndGetQueryGlobals(String timezone) throws Exception {
        plan(timezone, null);
        return QUERY_GLOBALS.get();
    }

    /**
     * Plans a transaction stream load with the given {@code timezone} and {@code columns} (null: not set). The load
     * stops before it executes, leaving what it planned in {@link #QUERY_GLOBALS} and {@link #PLANNED_DEFAULT}.
     */
    private static void plan(String timezone, String columns) throws Exception {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getFullName(), "t");
        HttpHeaders headers = new DefaultHttpHeaders();
        if (timezone != null) {
            headers.set(StreamLoadHttpHeader.HTTP_TIMEZONE, timezone);
        }
        if (columns != null) {
            headers.set(StreamLoadHttpHeader.HTTP_COLUMNS, columns);
        }
        long id = GlobalStateMgr.getCurrentState().getNextId();
        StreamLoadTask task = new StreamLoadTask(id, db, table, "label_time_zone_" + id, "root", "127.0.0.1",
                60_000L, 1, 0, System.currentTimeMillis(), WarehouseManager.DEFAULT_RESOURCE);

        QUERY_GLOBALS.set(null);
        PLANNED_DEFAULT.set(null);
        PLAN_START_TIME_MS.set(0);
        StarRocksException e = Assertions.assertThrows(StarRocksException.class,
                () -> task.unprotectedExecute(headers));
        Assertions.assertTrue(e.getMessage().contains(STOPPED), e.getMessage());
        Assertions.assertNotNull(QUERY_GLOBALS.get());
    }

    /** The constant the planner computed for the default of a column the load leaves out, or null if it reads it. */
    private static LocalDateTime getPlannedDefaultValue(LoadPlanner loadPlanner, String columnName) {
        ScanNode scanNode = loadPlanner.getScanNodes().get(0);
        int slotId = scanNode.getDesc().getSlots().stream()
                .filter(slot -> slot.getColumn() != null && slot.getColumn().getName().equalsIgnoreCase(columnName))
                .findFirst().orElseThrow().getId().asInt();
        TExpr expr = scanNode.getScanRangeLocations(0).get(0).getScan_range().getBroker_scan_range().getParams()
                .getExpr_of_dest_slot().get(slotId);
        for (TExprNode node : expr.getNodes()) {
            String value = node.isSetDate_literal() ? node.getDate_literal().getValue()
                    : node.isSetString_literal() ? node.getString_literal().getValue() : null;
            if (value != null) {
                return LocalDateTime.parse(value.substring(0, 19).replace(' ', 'T'));
            }
        }
        return null;
    }

    // DEFAULT CURRENT_TIMESTAMP of the last load planned must be the start time of its session, shown in the zone.
    private static void assertPlannedDefaultIsPlanStartTimeIn(String zone) {
        LocalDateTime expected = LocalDateTime.ofInstant(Instant.ofEpochMilli(PLAN_START_TIME_MS.get()),
                ZoneId.of(zone)).truncatedTo(ChronoUnit.SECONDS);
        Assertions.assertEquals(expected, PLANNED_DEFAULT.get());
    }
}
