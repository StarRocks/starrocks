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

package com.starrocks.load.routineload;

import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.MaterializedIndexMeta.SyncMvState;
import com.starrocks.catalog.OlapTable;
import com.starrocks.common.Config;
import com.starrocks.metric.MetricRepo;
import com.starrocks.persist.OriginStatementInfo;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Expectations;
import mockit.Injectable;
import mockit.Mock;
import mockit.MockUp;
import mockit.Verifications;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** A routine load into a table whose synchronous MV is unresolvable pauses with the reason. */
public class RoutineLoadSyncMvStatusTest {
    private static final String DB = "routine_load_sync_mv_status";

    private static long dbId;
    private static OlapTable table;
    private static String rejection;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        MetricRepo.init();
        StarRocksAssert sr = new StarRocksAssert(UtFrameUtils.createDefaultCtx());
        sr.withDatabase(DB).useDatabase(DB);
        sr.withTable("CREATE TABLE t (k INT, v INT) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 "
                + "PROPERTIES('replication_num'='1')");
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB);
        dbId = db.getId();
        table = (OlapTable) db.getTable("t");
        sr.withMaterializedView("CREATE MATERIALIZED VIEW m1 AS SELECT k, v + 1 AS x FROM t");
        MaterializedIndexMeta meta = table.getIndexMetaByMetaId(table.getIndexMetaIdByName("m1"));
        meta.setDefineStmt(new OriginStatementInfo("CREATE MATERIALIZED VIEW m1 AS SELECT k, missing + 1 AS x FROM t", 0));
        table.resolveSyncMvDefinition(meta.getIndexMetaId());
        MaterializedIndexMeta.SyncMvStatus status =
                table.getIndexMetaByMetaId(table.getIndexMetaIdByName("m1")).getSyncMvStatus();
        assertEquals(SyncMvState.UNRESOLVABLE, status.state());
        rejection = "Cannot load into table t: synchronous materialized view m1 is unresolvable: " + status.reason()
                + ". Drop the materialized view to resume loading.";
    }

    @Test
    public void testJobPaused(@Injectable RoutineLoadMgr routineLoadManager) throws Exception {
        assertPaused(routineLoadManager, 1L);
    }

    // The pipeline engine's planner fails first; the task falls back to the classic planner, which pauses the job.
    @Test
    public void testPipelineJobPaused(@Injectable RoutineLoadMgr routineLoadManager) throws Exception {
        boolean pipeline = Config.enable_pipeline_routine_load;
        Config.enable_pipeline_routine_load = true;
        try {
            assertPaused(routineLoadManager, 2L);
        } finally {
            Config.enable_pipeline_routine_load = pipeline;
        }
    }

    private static void assertPaused(RoutineLoadMgr routineLoadManager, long jobId) throws Exception {
        KafkaRoutineLoadJob job = new KafkaRoutineLoadJob(jobId, "job" + jobId, dbId, table.getId(),
                "127.0.0.1:9092", "topic");
        KafkaTaskInfo task = new KafkaTaskInfo(new UUID(jobId, 1), job, 20000, System.currentTimeMillis(),
                Map.of(0, 100L), Config.routine_load_task_timeout_second * 1000L);
        job.state = RoutineLoadJob.JobState.RUNNING;
        job.routineLoadTaskInfoList.add(task);
        new Expectations() {
            {
                routineLoadManager.checkTaskInJob(anyLong, (UUID) any);
                result = true;
                routineLoadManager.getJob(anyLong);
                result = job;
                routineLoadManager.takeBeTaskSlot(anyLong, anyLong);
                result = 10001L;
            }
        };
        new MockUp<KafkaTaskInfo>() {
            @Mock
            public boolean readyToExecute() {
                return true;
            }
        };

        RoutineLoadTaskScheduler scheduler = new RoutineLoadTaskScheduler(routineLoadManager);
        Exception e = assertThrows(Exception.class, () -> scheduler.scheduleOneTask(task));
        assertEquals(rejection, e.getMessage());
        assertEquals(RoutineLoadJob.JobState.PAUSED, job.getState());
        assertTrue(job.getPauseReason().contains(rejection), job.getPauseReason());
        new Verifications() {
            {
                routineLoadManager.releaseBeTaskSlot(anyLong, jobId, 10001L);
                times = 1;
            }
        };
    }
}
