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

import com.starrocks.common.Config;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.scheduler.persist.TaskRunStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;


public class TaskRunTest {

    private TaskRun taskRun;

    @BeforeEach
    public void setUp() {
        taskRun = new TaskRun();
    }

    @Test
    public void testDefaultTimeout() {
        taskRun.setProperties(null);
        assertEquals(Config.task_runs_timeout_second, taskRun.getExecuteTimeoutS());
    }

    @Test
    public void testQueryTimeoutProperty() {
        Map<String, String> props = new HashMap<>();
        props.put(SessionVariable.QUERY_TIMEOUT, "120");
        taskRun.setProperties(props);
        assertEquals(Math.max(120, Config.task_runs_timeout_second), taskRun.getExecuteTimeoutS());
    }

    @Test
    public void testInsertTimeoutProperty() {
        Map<String, String> props = new HashMap<>();
        props.put(SessionVariable.INSERT_TIMEOUT, "200");
        taskRun.setProperties(props);
        assertEquals(Math.max(200, Config.task_runs_timeout_second), taskRun.getExecuteTimeoutS());
    }

    @Test
    public void testInvalidTimeoutValue() {
        Map<String, String> props = new HashMap<>();
        props.put(SessionVariable.QUERY_TIMEOUT, "invalid");
        taskRun.setProperties(props);
        assertEquals(Config.task_runs_timeout_second, taskRun.getExecuteTimeoutS());
    }

    @Test
    public void testNegativeTimeoutValue() {
        Map<String, String> props = new HashMap<>();
        props.put(SessionVariable.QUERY_TIMEOUT, "-10");
        taskRun.setProperties(props);
        assertEquals(Config.task_runs_timeout_second, taskRun.getExecuteTimeoutS());
    }

    @Test
    public void testRefreshTaskPropertiesNonMvTask() {
        // Create a non-MV task
        Task task = new Task("regular-task");
        task.setSource(Constants.TaskSource.INSERT);

        taskRun.setTask(task);
        taskRun.setProperties(new HashMap<>());

        ConnectContext ctx = new ConnectContext(null);

        // Call refreshTaskProperties for non-MV task
        Map<String, String> newProperties = taskRun.refreshTaskProperties(ctx);

        // Should return empty properties for non-MV tasks
        assertTrue(newProperties.isEmpty());
    }

    @Test
    public void testRefreshTaskPropertiesMvIdNotSet() {
        // Create an MV task but without MV_ID in properties
        Task task = new Task("mv-task");
        task.setSource(Constants.TaskSource.MV);

        Map<String, String> props = new HashMap<>();
        // Intentionally not setting MV_ID
        taskRun.setProperties(props);
        taskRun.setTask(task);

        ConnectContext ctx = new ConnectContext(null);
        ctx.setDatabase("test_db");

        // Call refreshTaskProperties - should handle missing MV_ID gracefully
        Map<String, String> newProperties = taskRun.refreshTaskProperties(ctx);

        // Should return empty properties when MV_ID is not set
        assertTrue(newProperties.isEmpty());
    }

    @Test
    public void testTaskRunPropertiesConstants() {
        // Verify the constants are defined correctly
        assertEquals("mvId", TaskRun.MV_ID);
        assertEquals("PARTITION_START", TaskRun.PARTITION_START);
        assertEquals("PARTITION_END", TaskRun.PARTITION_END);
        assertEquals("FORCE", TaskRun.FORCE);
        assertEquals("MV_REFRESH_JOB_PROCESS_START_TIME", TaskRun.MV_REFRESH_JOB_PROCESS_START_TIME);
        assertFalse(TaskRun.MV_UNCOPYABLE_PROPERTIES.contains(TaskRun.MV_REFRESH_JOB_PROCESS_START_TIME),
                "must copy to the next batch or the duration start never reaches the terminal run");
        assertFalse(TaskRun.MV_COMPARABLE_PROPERTIES.contains(TaskRun.MV_REFRESH_JOB_PROCESS_START_TIME),
                "must not participate in pending-run merge equality");
    }

    @Test
    public void seedRefreshJobProcessStartTimeWritesPositiveTimestamp() {
        Map<String, String> newProperties = new HashMap<>();
        TaskRunStatus status = new TaskRunStatus();
        status.setProcessStartTime(1718000000123L);

        TaskRun.seedRefreshJobProcessStartTime(newProperties, status);

        assertEquals("1718000000123", newProperties.get(TaskRun.MV_REFRESH_JOB_PROCESS_START_TIME));
    }

    @Test
    public void seedRefreshJobProcessStartTimeSkipsUnknownZero() {
        Map<String, String> newProperties = new HashMap<>();
        TaskRunStatus status = new TaskRunStatus();
        status.setProcessStartTime(0L);

        TaskRun.seedRefreshJobProcessStartTime(newProperties, status);

        assertFalse(newProperties.containsKey(TaskRun.MV_REFRESH_JOB_PROCESS_START_TIME));
    }

    @Test
    public void seedRefreshJobProcessStartTimeDoesNotOverwrite() {
        Map<String, String> newProperties = new HashMap<>();
        newProperties.put(TaskRun.MV_REFRESH_JOB_PROCESS_START_TIME, "111");
        TaskRunStatus status = new TaskRunStatus();
        status.setProcessStartTime(1718000000123L);

        TaskRun.seedRefreshJobProcessStartTime(newProperties, status);

        assertEquals("111", newProperties.get(TaskRun.MV_REFRESH_JOB_PROCESS_START_TIME));
    }

    @Test
    public void testRunsFromBothSidesOfAVersionMapResetDoNotMerge() {
        Map<String, String> range = new HashMap<>();
        range.put(TaskRun.MV_ID, "1");
        range.put(TaskRun.PARTITION_START, "p1");
        range.put(TaskRun.PARTITION_END, "p2");
        Map<String, String> beforeReset = new HashMap<>(range);
        beforeReset.put(TaskRun.MV_VERSION_MAP_RESET_EPOCH, "2");
        Map<String, String> afterReset = new HashMap<>(range);
        afterReset.put(TaskRun.MV_VERSION_MAP_RESET_EPOCH, "4");
        ExecuteOption staleBatch = new ExecuteOption(Constants.TaskRunPriority.LOWEST.value(), true, beforeReset);

        assertFalse(staleBatch.isMergeableWith(
                new ExecuteOption(Constants.TaskRunPriority.LOWEST.value(), true, afterReset)));
        assertFalse(staleBatch.isMergeableWith(
                new ExecuteOption(Constants.TaskRunPriority.LOWEST.value(), true, new HashMap<>(range))));
        // The batches of one job carry the same epoch and still merge.
        assertTrue(staleBatch.isMergeableWith(
                new ExecuteOption(Constants.TaskRunPriority.LOWEST.value(), true, new HashMap<>(beforeReset))));
        assertFalse(TaskRun.MV_UNCOPYABLE_PROPERTIES.contains(TaskRun.MV_VERSION_MAP_RESET_EPOCH),
                "must copy to the next batch, which is fenced by its job's epoch");
    }

    @Test
    public void testSeedVersionMapResetEpoch() {
        Map<String, String> newProperties = new HashMap<>();
        TaskRun.seedVersionMapResetEpoch(newProperties, -1);
        assertFalse(newProperties.containsKey(TaskRun.MV_VERSION_MAP_RESET_EPOCH));
        TaskRun.seedVersionMapResetEpoch(newProperties, 2);
        assertEquals("2", newProperties.get(TaskRun.MV_VERSION_MAP_RESET_EPOCH));
        // A later batch keeps the epoch its job's first run read.
        TaskRun.seedVersionMapResetEpoch(newProperties, 4);
        assertEquals("2", newProperties.get(TaskRun.MV_VERSION_MAP_RESET_EPOCH));
    }

    @Test
    public void testSessionPrefixedInsertTimeoutProperty() {
        int oldTtl = Config.task_ttl_second;
        Config.task_ttl_second = 300000;
        try {
            Map<String, String> props = new HashMap<>();
            // session variables are stored with a "session." prefix
            props.put(PropertyAnalyzer.PROPERTIES_MATERIALIZED_VIEW_SESSION_PREFIX + SessionVariable.INSERT_TIMEOUT, "259200");
            taskRun.setProperties(props);
            // Before the fix this returned task_runs_timeout_second (14400) because the
            // prefixed key never matched; after the fix it honors 259200 (capped by ttls).
            assertEquals(Math.min(259200, Config.task_runs_ttl_second), taskRun.getExecuteTimeoutS());
        } finally {
            Config.task_ttl_second = oldTtl;
        }
    }

    @Test
    public void testSessionPrefixedQueryTimeoutProperty() {
        int oldTtl = Config.task_ttl_second;
        Config.task_ttl_second = 300000;
        try {
            Map<String, String> props = new HashMap<>();
            props.put(PropertyAnalyzer.PROPERTIES_MATERIALIZED_VIEW_SESSION_PREFIX + SessionVariable.QUERY_TIMEOUT, "259200");
            taskRun.setProperties(props);
            assertEquals(Math.min(259200, Config.task_runs_ttl_second), taskRun.getExecuteTimeoutS());
        } finally {
            Config.task_ttl_second = oldTtl;
        }
    }

    @Test
    public void testBareInsertTimeoutStillWorks() {
        int oldTtl = Config.task_ttl_second;
        Config.task_ttl_second = 300000;
        try {
            Map<String, String> props = new HashMap<>();
            props.put(SessionVariable.INSERT_TIMEOUT, "259200");
            taskRun.setProperties(props);
            assertEquals(Math.min(259200, Config.task_runs_ttl_second), taskRun.getExecuteTimeoutS());
        } finally {
            Config.task_ttl_second = oldTtl;
        }
    }

    @Test
    public void testRangerAccessClusterNameIsNotTakenFromTaskProperties() {
        // A task or MV refresh runs in its own context: neither its stored properties nor the submitting
        // session's pin may set ranger_access_cluster_name; other session properties still apply.
        Task task = new Task("ranger-task");
        task.setSource(Constants.TaskSource.INSERT);
        task.setCatalogName("internal");
        task.setDbName("db1");
        task.setDefinition("INSERT INTO t SELECT 1");

        ConnectContext submitter = new ConnectContext(null);
        submitter.getSessionVariable().setRangerAccessClusterName("pinned");

        Map<String, String> props = new HashMap<>();
        String prefix = PropertyAnalyzer.PROPERTIES_MATERIALIZED_VIEW_SESSION_PREFIX;
        props.put(prefix + SessionVariable.RANGER_ACCESS_CLUSTER_NAME, "from-task");
        props.put(prefix + "RANGER_ACCESS_CLUSTER_NAME", "upper");
        props.put(SessionVariable.RANGER_ACCESS_CLUSTER_NAME, "bare");
        props.put(prefix + SessionVariable.QUERY_TIMEOUT, "77");

        TaskRun run = new TaskRun();
        run.setTask(task);
        run.setConnectContext(submitter);
        run.setProperties(props);
        run.initStatus(UUID.randomUUID().toString(), System.currentTimeMillis());
        try {
            TaskRunContext trc = run.buildTaskRunContext();
            assertEquals("", trc.getCtx().getSessionVariable().getRangerAccessClusterName());
            assertEquals(77, trc.getCtx().getSessionVariable().getQueryTimeoutS());
            assertTrue(trc.getProperties().keySet().stream()
                    .noneMatch(k -> k.toLowerCase(Locale.ROOT).contains(SessionVariable.RANGER_ACCESS_CLUSTER_NAME)));
        } finally {
            ConnectContext.remove();
        }
    }
}
