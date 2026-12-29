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

package com.starrocks.metric;

import com.codahale.metrics.Histogram;
import com.starrocks.alter.SchemaChangeHandler;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.MaterializedIndexMeta.SyncMvState;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.SyncMvDefinitionRecord;
import com.starrocks.catalog.Table;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.monitor.jvm.JvmStats;
import com.starrocks.persist.OriginStatementInfo;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** mv_sync_inactive_count counts the visible synchronous materialized views that are not usable, by state. */
public class SyncMvInactiveCountTest {
    private static final String DB = "sync_mv_inactive_count";

    private static StarRocksAssert sr;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        UtFrameUtils.stopBackgroundSchemaChangeHandler(60000);
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        sr = new StarRocksAssert(ctx);
        sr.withDatabase(DB).useDatabase(DB);
    }

    @AfterEach
    public void dropTables() {
        for (Table table : db().getTables()) {
            db().dropTable(table.getId());
        }
    }

    @Test
    public void testCountsByState() throws Exception {
        OlapTable table = createTable();
        sr.withMaterializedView("CREATE MATERIALIZED VIEW m_normal AS SELECT k, v + 1 AS x FROM t");
        sr.withMaterializedView("CREATE MATERIALIZED VIEW m_changed AS SELECT k, v + 2 AS y FROM t");
        sr.withMaterializedView("CREATE MATERIALIZED VIEW m_unresolvable AS SELECT k, v + 3 AS z FROM t");
        assertEquals(Map.of("definition_changed", 0L, "unresolvable", 0L), collect());

        // The recorded type of mv_y no longer matches its expression.
        MaterializedIndexMeta changed = mv(table, "m_changed");
        changed.setSyncMvRecord(new SyncMvDefinitionRecord(changed.getSyncMvRecord().getSqlMode(), Map.of("mv_y", "INT")));
        table.resolveSyncMvDefinition(changed.getIndexMetaId());
        assertEquals(SyncMvState.DEFINITION_CHANGED, mv(table, "m_changed").getSyncMvStatus().state());

        makeUnresolvable(table);

        // A shadow index of the unresolvable MV, as a running schema change registers one, is not counted.
        long shadowId = GlobalStateMgr.getCurrentState().getNextId();
        MaterializedIndexMeta shadow = mv(table, "m_unresolvable").shallowCopy();
        shadow.setIndexMetaIdForRestore(shadowId);
        table.getIndexMetaIdToMeta().put(shadowId, shadow);
        table.getIndexNameToMetaId().put(SchemaChangeHandler.SHADOW_NAME_PREFIX + "m_unresolvable", shadowId);
        table.getPartitions().iterator().next().getDefaultPhysicalPartition()
                .createRollupIndex(new MaterializedIndex(shadowId, MaterializedIndex.IndexState.SHADOW));

        assertEquals(Map.of("definition_changed", 1L, "unresolvable", 1L), collect());
    }

    // A table whose lock another thread holds is skipped, so a writer never stalls the scrape.
    @Test
    public void testSkipsLockedTable() throws Exception {
        OlapTable table = createTable();
        sr.withMaterializedView("CREATE MATERIALIZED VIEW m_unresolvable AS SELECT k, v + 3 AS z FROM t");
        makeUnresolvable(table);
        assertEquals(Map.of("definition_changed", 0L, "unresolvable", 1L), collect());

        long dbId = db().getId();
        CountDownLatch locked = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Thread writer = new Thread(() -> {
            Locker locker = new Locker();
            locker.lockTableWithIntensiveDbLock(dbId, table.getId(), LockType.WRITE);
            try {
                locked.countDown();
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                locker.unLockTableWithIntensiveDbLock(dbId, table.getId(), LockType.WRITE);
            }
        });
        writer.start();
        try {
            locked.await();
            assertEquals(Map.of("definition_changed", 0L, "unresolvable", 0L), collect());
        } finally {
            release.countDown();
            writer.join();
        }
        assertEquals(Map.of("definition_changed", 0L, "unresolvable", 1L), collect());
    }

    private static OlapTable createTable() throws Exception {
        sr.withTable("CREATE TABLE t (k INT, v INT) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 "
                + "PROPERTIES('replication_num'='1')");
        return (OlapTable) db().getTable("t");
    }

    // The statement now reads a column the table does not have.
    private static void makeUnresolvable(OlapTable table) {
        MaterializedIndexMeta unresolvable = mv(table, "m_unresolvable");
        unresolvable.setDefineStmt(new OriginStatementInfo(
                "CREATE MATERIALIZED VIEW m_unresolvable AS SELECT k, missing + 3 AS z FROM t", 0));
        table.resolveSyncMvDefinition(unresolvable.getIndexMetaId());
        assertEquals(SyncMvState.UNRESOLVABLE, mv(table, "m_unresolvable").getSyncMvStatus().state());
    }

    private static Map<String, Long> collect() {
        Map<String, Long> countByState = new HashMap<>();
        MaterializedViewMetricsRegistry.collectSyncMvInactiveCount(new MetricVisitor("") {
            @Override
            public void visit(Metric metric) {
                assertEquals("mv_sync_inactive_count", metric.getName());
                assertEquals(1, metric.getLabels().size());
                MetricLabel label = (MetricLabel) metric.getLabels().get(0);
                assertEquals("state", label.getKey());
                countByState.put(label.getValue(), (Long) metric.getValue());
            }

            @Override
            public void visitJvm(JvmStats jvmStats) {
            }

            @Override
            public void visitHistogram(String name, Histogram histogram) {
            }

            @Override
            public void visitHistogram(HistogramMetric histogram) {
            }

            @Override
            public void getNodeInfo() {
            }

            @Override
            public String build() {
                return "";
            }
        });
        return countByState;
    }

    private static MaterializedIndexMeta mv(OlapTable table, String name) {
        return table.getIndexMetaByMetaId(table.getIndexMetaIdByName(name));
    }

    private static Database db() {
        return GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB);
    }
}
