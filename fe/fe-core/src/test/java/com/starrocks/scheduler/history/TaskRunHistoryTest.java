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

package com.starrocks.scheduler.history;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.google.gson.JsonParser;
import com.google.gson.JsonSyntaxException;
import com.starrocks.common.Config;
import com.starrocks.common.FeConstants;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SimpleExecutor;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.scheduler.Constants;
import com.starrocks.scheduler.TaskRun;
import com.starrocks.scheduler.persist.ArchiveTaskRunsLog;
import com.starrocks.scheduler.persist.MVTaskRunExtraMessage;
import com.starrocks.scheduler.persist.TaskRunStatus;
import com.starrocks.sql.common.PListCell;
import com.starrocks.statistic.StatisticsMetaManager;
import com.starrocks.statistic.StatsConstants;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TGetTasksParams;
import com.starrocks.thrift.TRequestPagination;
import com.starrocks.thrift.TResultBatch;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.apache.commons.lang3.StringEscapeUtils;
import org.apache.logging.log4j.util.Strings;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.text.MessageFormat;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TaskRunHistoryTest {

    @BeforeAll
    public static void beforeAll() {
        UtFrameUtils.createMinStarRocksCluster();
        FeConstants.runningUnitTest = false;
    }

    @Test
    public void testTaskRunStatusSerialization() {
        TaskRunStatus status = new TaskRunStatus();
        String json = status.toJSON();
        TaskRunStatus b = TaskRunStatus.fromJson(json);
        assertEquals(status.toJSON(), b.toJSON());
    }

    @Test
    public void testCRUD(@Mocked SimpleExecutor repo) {
        TaskRunStatus status = new TaskRunStatus();
        status.setQueryId("aaa");
        status.setTaskName("t1");
        status.setState(Constants.TaskRunState.SUCCESS);
        new MockUp<TableKeeper>() {
            @Mock
            public boolean isReady() {
                return true;
            }
        };
        String jsonString = StringEscapeUtils.escapeJava(GsonUtils.GSON.toJson(status));
        new Expectations() {
            {
                repo.executeDML(String.format("INSERT INTO _statistics_.task_run_history (task_id, task_run_id, task_name, " +
                        "task_state, create_time, finish_time, expire_time, history_content_json) " +
                        "VALUES(0, 'aaa', 't1', 'SUCCESS', '1970-01-01 08:00:00', " +
                        "'1970-01-01 08:00:00', '1970-01-01 08:00:00', " +
                        "'%s')", jsonString));
            }
        };

        TaskRunHistoryTable history = new TaskRunHistoryTable();
        history.addHistory(status);

        // lookup by params
        TGetTasksParams params = new TGetTasksParams();
        new Expectations() {
            {
                repo.executeDQL("SELECT history_content_json FROM _statistics_.task_run_history WHERE TRUE AND  " +
                        "get_json_string(history_content_json, 'dbName') IN ('d1', 'default_cluster:d1') " +
                        "ORDER BY create_time DESC LIMIT 10000", anyInt);
            }
        };
        params.setDb("d1");
        history.lookup(params);

        new Expectations() {
            {
                repo.executeDQL("SELECT history_content_json FROM _statistics_.task_run_history WHERE TRUE AND  " +
                        "task_state = 'SUCCESS'" +
                        " ORDER BY create_time DESC LIMIT " + Config.task_runs_max_history_number, anyInt);
            }
        };
        params.setDb(null);
        params.setState("SUCCESS");
        history.lookup(params);

        new Expectations() {
            {
                repo.executeDQL("SELECT history_content_json FROM _statistics_.task_run_history WHERE TRUE AND  " +
                        "task_name = 't1'" +
                        " ORDER BY create_time DESC LIMIT " + Config.task_runs_max_history_number, anyInt);
            }
        };
        params.setDb(null);
        params.setState(null);
        params.setTask_name("t1");
        history.lookup(params);

        new Expectations() {
            {
                repo.executeDQL("SELECT history_content_json FROM _statistics_.task_run_history WHERE TRUE AND  " +
                        "task_run_id = 'q1'" +
                        " ORDER BY create_time DESC LIMIT " + Config.task_runs_max_history_number, anyInt);
            }
        };
        params.setDb(null);
        params.setState(null);
        params.setTask_name(null);
        params.setQuery_id("q1");
        history.lookup(params);

        // lookup by task names
        String dbName = "";
        Set<String> taskNames = Set.of("t1", "t2");
        new Expectations() {
            {
                repo.executeDQL("SELECT history_content_json FROM _statistics_.task_run_history WHERE TRUE AND  " +
                        "task_name IN ('t1','t2')", anyInt);
            }
        };
        history.lookupByTaskNames(dbName, taskNames);

        // test for pagination argument
        params.setPagination(new TRequestPagination());
        params.getPagination().setLimit(100);
        new Expectations() {
            {
                repo.executeDQL("SELECT history_content_json FROM _statistics_.task_run_history WHERE TRUE AND  " +
                        "task_run_id = 'q1' LIMIT 100", anyInt);
            }
        };
        history.lookup(params);
    }

    @Test
    public void testKeeper(@Mocked SimpleExecutor repo) {
        TableKeeper keeper = TaskRunHistoryTable.createKeeper();
        assertEquals(StatsConstants.STATISTICS_DB_NAME, keeper.getDatabaseName());
        assertEquals(TaskRunHistoryTable.TABLE_NAME, keeper.getTableName());
        assertEquals(TaskRunHistoryTable.CREATE_TABLE, keeper.getCreateTableSql());

        // database not exists
        new Expectations() {
            {
                keeper.checkDatabaseExists();
                result = false;
            }
        };
        keeper.run();
        assertFalse(keeper.checkTableExists());

        // create table
        new StatisticsMetaManager().createStatisticsTablesForTest();
        new Expectations() {
            {
                repo.executeDDL("CREATE TABLE IF NOT EXISTS _statistics_.task_run_history (task_id bigint NOT NULL, " +
                        "task_run_id string NOT NULL, create_time datetime NOT NULL, " +
                        "task_name string NOT NULL, task_state STRING NOT NULL, finish_time datetime NOT NULL, " +
                        "expire_time datetime NOT NULL, history_content_json JSON NOT NULL)PRIMARY KEY " +
                        "(task_id, task_run_id, create_time) PARTITION BY date_trunc('DAY', create_time) " +
                        "DISTRIBUTED BY HASH(task_id) BUCKETS 8 PROPERTIES( 'replication_num' = '1', " +
                        "'partition_live_number' = '7')");
            }
        };
        keeper.run();
        assertFalse(keeper.isTableCorrected());

        new MockUp<SystemInfoService>() {
            @Mock
            public int getTotalBackendNumber() {
                return 3;
            }
        };
        // correct table replicas
        keeper.run();
    }

    @Test
    public void testHistoryVacuum(@Mocked SimpleExecutor repo) {
        new MockUp<TableKeeper>() {
            @Mock
            public boolean isReady() {
                return true;
            }
        };

        TaskRunHistory history = new TaskRunHistory();

        // prepare
        long currentTime = 1720165070904L;
        TaskRunStatus run1 = new TaskRunStatus();
        run1.setExpireTime(currentTime - 1);
        run1.setQueryId("q1");
        run1.setTaskName("t1");
        run1.setState(Constants.TaskRunState.RUNNING);
        history.addHistory(run1);
        TaskRunStatus run2 = new TaskRunStatus();
        run2.setExpireTime(currentTime + 10000);
        run2.setQueryId("q2");
        run2.setTaskName("t2");
        run2.setState(Constants.TaskRunState.SUCCESS);
        history.addHistory(run2);
        assertEquals(2, history.getInMemoryHistory().size());

        history.vacuum(true);
        assertEquals(1, history.getInMemoryHistory().size());

        // vacuum failed
        new Expectations() {
            {
                repo.executeDML(anyString);
                result = new RuntimeException("insert failed");
            }
        };
        TaskRunStatus run3 = new TaskRunStatus();
        run3.setExpireTime(System.currentTimeMillis() + 10000);
        run3.setQueryId("q3");
        run3.setTaskName("t3");
        run3.setState(Constants.TaskRunState.SUCCESS);
        history.addHistory(run3);
        history.vacuum(true);
        assertEquals(2, history.getInMemoryHistory().size());
    }

    /**
     * A failed archive INSERT must not drop the in-memory history. StmtExecutor swallows the
     * failure by only recording it in the ConnectContext state, so the archive has to detect it:
     * otherwise the finished task run is erased from both memory and the history table, and
     * callers waiting for that task run (e.g. OptimizeJobV2) never see it finish.
     */
    @Test
    public void testHistoryVacuumKeepsStateWhenInsertFailsSilently() {
        new MockUp<TableKeeper>() {
            @Mock
            public boolean isReady() {
                return true;
            }
        };
        new MockUp<StmtExecutor>() {
            @Mock
            public void execute() {
                ConnectContext.get().getState()
                        .setError("Tablet lost replicas. Check if any backend is down or not. tablet_id: 10093");
            }
        };

        TaskRunHistory history = new TaskRunHistory();
        TaskRunStatus run = new TaskRunStatus();
        run.setExpireTime(System.currentTimeMillis() + 10000);
        run.setQueryId("q1");
        run.setTaskName("t1");
        run.setState(Constants.TaskRunState.SUCCESS);
        history.addHistory(run);

        history.vacuum(true);
        assertEquals(1, history.getInMemoryHistory().size());
    }

    @Test
    public void testHistoryVacuumSkipArchive(@Mocked SimpleExecutor repo) {
        new MockUp<TableKeeper>() {
            @Mock
            public boolean isReady() {
                return true;
            }
        };

        TaskRunHistory history = new TaskRunHistory();
        TaskRunStatus run = new TaskRunStatus();
        run.setExpireTime(System.currentTimeMillis() + 10000);
        run.setQueryId("q3");
        run.setTaskName("t3");
        run.setState(Constants.TaskRunState.SUCCESS);
        history.addHistory(run);
        history.vacuum(false);
        assertEquals(1, history.getInMemoryHistory().size());
    }

    @Test
    public void testDisableArchiveHistory() {
        Config.enable_task_history_archive = false;
        TaskRunHistory history = new TaskRunHistory();

        // prepare
        long currentTime = 1720165070904L;
        TaskRunStatus run1 = new TaskRunStatus();
        run1.setExpireTime(currentTime - 1);
        run1.setQueryId("q1");
        run1.setTaskName("t1");
        run1.setState(Constants.TaskRunState.RUNNING);
        history.addHistory(run1);
        TaskRunStatus run2 = new TaskRunStatus();
        run2.setExpireTime(currentTime + 10000);
        run2.setQueryId("q2");
        run2.setTaskName("t2");
        run2.setState(Constants.TaskRunState.SUCCESS);
        history.addHistory(run2);
        assertEquals(2, history.getInMemoryHistory().size());

        // run, trigger the expiration
        history.vacuum(true);
        Assertions.assertEquals(0, history.getInMemoryHistory().size());

        Config.enable_task_history_archive = true;
    }

    @Test
    public void testLookBadHistory() {
        try {
            String jsonString = "{\"data\":[{\"createTime\": 1723679736257, \"dbName\": " +
                    "\"default_cluster:test_rename_columnb190692a_5a98_11ef_aa5e_00163e0e489a\", \"errorCode\": 0, " +
                    "\"expireTime\": 1723765136257, \"finishTime\": 1723679737239, \"mergeRedundant\": true, " +
                    "\"mvExtraMessage\": {\"basePartitionsToRefreshMap\": {\"t1\": [\"p3\"]}, \"executeOption\": " +
                    "{\"isManual\": false, \"isMergeRedundant\": true, \"isReplay\": false, \"isSync\": false, " +
                    "\"priority\": 100, \"taskRunProperties\": {\"PARTITION_END\": \"4\", " +
                    "\"PARTITION_START\": \"3\", \"START_TASK_RUN_ID\": \"b1f755a8-5a98-11ef-9acf-00163e08a129\", " +
                    "\"compression\": \"LZ4\", \"datacache\": {\"enable\": \"true\"}, \"enable_async_write_back\": " +
                    "\"false\", \"mvId\": \"490884\", \"replicated_storage\": \"true\", \"replication_num\": \"1\"}}, " +
                    "\"forceRefresh\": false, \"mvPartitionsToRefresh\": [\"p3\"], \"partitionEnd\": \"4\", " +
                    "\"partitionStart\": \"3\", \"processStartTime\": 1723679736946, \"refBasePartitionsToRefreshMap\": " +
                    "{\"t1\": [\"p3\"]}}, \"postRun\": \"ANALYZE SAMPLE TABLE mv1 WITH ASYNC MODE\", \"priority\": 100, " +
                    "\"processStartTime\": 1723679736946, \"progress\": 100, \"properties\": " +
                    "{\"PARTITION_END\": \"4\", \"PARTITION_START\": \"3\", \"START_TASK_RUN_ID\": " +
                    "\"b1f755a8-5a98-11ef-9acf-00163e08a129\", \"compression\": \"LZ4\", \"datacache\": " +
                    "{\"enable\": \"true\"}, \"enable_async_write_back\": \"false\", \"mvId\": \"490884\", " +
                    "\"replicated_storage\": \"true\", \"replication_num\": \"1\"}, \"queryId\": " +
                    "\"b35dc350-5a98-11ef-9acf-00163e08a129\", \"source\": \"MV\", \"startTaskRunId\": " +
                    "\"b1f755a8-5a98-11ef-9acf-00163e08a129\", \"state\": \"SUCCESS\", \"taskId\": 490886, " +
                    "\"taskName\": \"mv-490884\", \"user\": \"root\", \"userIdentity\": {\"host\": \"%\", " +
                    "\"isDomain\": false, \"user\": \"root\"}}]}";
            List<TaskRunStatus> ans = TaskRunStatus.TaskRunStatusJSONRecord.fromJson(jsonString).data;
            Preconditions.checkArgument(ans == null);
        } catch (Exception e) {
            Assertions.assertInstanceOf(JsonSyntaxException.class, e);
        }
    }

    @Test
    public void testTaskRunStatusSerDer() {
        TaskRunStatus status = new TaskRunStatus();
        Map<String, String> properties = new HashMap<>();
        properties.put("datacache", "{\"enable\": \"true\"}");
        status.setProperties(properties);
        String json = GsonUtils.GSON.toJson(status);
        Assertions.assertEquals(json, GsonUtils.GSON.toJson(status));
    }
    @Test
    public void testCase1() {
        TaskRunStatus status = new TaskRunStatus();
        Map<String, String> properties = new HashMap<>();
        properties.put("datacache", "{\"enable\": \"true\"}");
        status.setProperties(properties);
        GsonUtils.GSON.toJson(status);
        String res = MessageFormat.format("{0}", Strings.quote(status.toJSON()));
        Assertions.assertTrue(res.contains("\"datacache\":\"{\\\"enable\\\": \\\"true\\\"}\""));
    }

    private TaskRunStatus createTaskRunStatus(long createdTime) {
        TaskRunStatus status = new TaskRunStatus();
        status.setCreateTime(createdTime);
        status.setExpireTime(createdTime + 10000);
        status.setQueryId("q1");
        status.setTaskName("t1");
        status.setState(Constants.TaskRunState.SUCCESS);
        return status;
    }

    @Test
    public void testLookByTaskNamesOrder(@Mocked SimpleExecutor repo) {
        new MockUp<TableKeeper>() {
            @Mock
            public boolean isReady() {
                return true;
            }
        };

        TaskRunHistoryTable history = new TaskRunHistoryTable();
        List<TaskRunStatus> taskRuns = Lists.newArrayList();
        for (int i = 0; i < 10; i++) {
            TaskRunStatus status = createTaskRunStatus(i);
            taskRuns.add(status);
        }
        // shuffle the taskRuns' order
        Collections.shuffle(taskRuns);
        new MockUp<SimpleExecutor>() {
            @Mock
            public List<TResultBatch> executeDQL(String sql, int queryTimeoutSeconds) {
                TaskRunStatus.TaskRunStatusJSONRecord record = new TaskRunStatus.TaskRunStatusJSONRecord();
                record.data = taskRuns;
                String json = GsonUtils.GSON.toJson(record);

                TResultBatch resultBatch = new TResultBatch();
                ByteBuffer buffer = ByteBuffer.wrap(json.getBytes());
                resultBatch.setRows(Lists.newArrayList(buffer));
                return Lists.newArrayList(resultBatch);
            }
        };
        // lookup by task names
        String dbName = "";
        Set<String> taskNames = Set.of("t1", "t2");
        List<TaskRunStatus> result = history.lookupByTaskNames(dbName, taskNames);
        Assertions.assertEquals(10, result.size());
        // result always sorted by createTime desc
        for (int i = 0; i < 10; i++) {
            Assertions.assertEquals(9 - i, result.get(i).getCreateTime());
        }
    }

    @Test
    public void testLookOrder(@Mocked SimpleExecutor repo) {
        new MockUp<TableKeeper>() {
            @Mock
            public boolean isReady() {
                return true;
            }
        };

        TaskRunHistoryTable history = new TaskRunHistoryTable();
        List<TaskRunStatus> taskRuns = Lists.newArrayList();
        for (int i = 0; i < 10; i++) {
            TaskRunStatus status = createTaskRunStatus(i);
            taskRuns.add(status);
        }

        // shuffle the taskRuns' order
        Collections.shuffle(taskRuns);

        new MockUp<SimpleExecutor>() {
            @Mock
            public List<TResultBatch> executeDQL(String sql, int queryTimeoutSeconds) {
                TaskRunStatus.TaskRunStatusJSONRecord record = new TaskRunStatus.TaskRunStatusJSONRecord();
                record.data = taskRuns;
                String json = GsonUtils.GSON.toJson(record);
                TResultBatch resultBatch = new TResultBatch();
                ByteBuffer buffer = ByteBuffer.wrap(json.getBytes());
                resultBatch.setRows(Lists.newArrayList(buffer));
                return Lists.newArrayList(resultBatch);
            }
        };
        // lookup by params
        TGetTasksParams params = new TGetTasksParams();
        params.setDb(null);
        params.setState(null);
        params.setTask_name("t1");
        List<TaskRunStatus> result = history.lookup(params);
        Assertions.assertEquals(10, result.size());
        // result always sorted by createTime desc
        for (int i = 0; i < 10; i++) {
            Assertions.assertEquals(9 - i, result.get(i).getCreateTime());
        }
    }

    @Test
    public void testLookupEscapesSqlLiteral(@Mocked SimpleExecutor repo) {
        TaskRunHistoryTable history = new TaskRunHistoryTable();

        // A TASK_NAME value carrying single quotes must have them doubled so it cannot close the
        // string literal and inject SQL into the privileged internal repository (root) query.
        new Expectations() {
            {
                repo.executeDQL("SELECT history_content_json FROM _statistics_.task_run_history WHERE TRUE AND  " +
                        "task_name = 't1'' OR ''1''=''1'" +
                        " ORDER BY create_time DESC LIMIT " + Config.task_runs_max_history_number, anyInt);
            }
        };
        TGetTasksParams params = new TGetTasksParams();
        params.setTask_name("t1' OR '1'='1");
        history.lookup(params);

        // Same hardening for the QUERY_ID predicate (maps to task_run_id).
        new Expectations() {
            {
                repo.executeDQL("SELECT history_content_json FROM _statistics_.task_run_history WHERE TRUE AND  " +
                        "task_run_id = 'q1'' UNION SELECT 1 -- '" +
                        " ORDER BY create_time DESC LIMIT " + Config.task_runs_max_history_number, anyInt);
            }
        };
        TGetTasksParams params2 = new TGetTasksParams();
        params2.setQuery_id("q1' UNION SELECT 1 -- ");
        history.lookup(params2);

        // And for the IN-list path used by lookupByTaskNames.
        new Expectations() {
            {
                repo.executeDQL("SELECT history_content_json FROM _statistics_.task_run_history WHERE TRUE AND  " +
                        "task_name IN ('a'',''b')", anyInt);
            }
        };
        history.lookupByTaskNames("", Set.of("a','b"));

        // Backslash must also be escaped: a value ending in '\' would otherwise escape the closing
        // quote (StarRocks honors backslash escapes in string literals), so the following predicate
        // could be smuggled out of the literal. Quote-doubling alone is not enough here.
        new Expectations() {
            {
                repo.executeDQL("SELECT history_content_json FROM _statistics_.task_run_history WHERE TRUE AND  " +
                        "task_name = 'x\\\\' AND  task_run_id = ' UNION SELECT 1 -- '" +
                        " ORDER BY create_time DESC LIMIT " + Config.task_runs_max_history_number, anyInt);
            }
        };
        TGetTasksParams params3 = new TGetTasksParams();
        params3.setTask_name("x\\");
        params3.setQuery_id(" UNION SELECT 1 -- ");
        history.lookup(params3);
    }

    @Test
    public void testArchiveRedactsCredentialsInDefinition() {
        new MockUp<TableKeeper>() {
            @Mock
            public boolean isReady() {
                return true;
            }
        };
        List<String> inserts = Lists.newArrayList();
        new MockUp<SimpleExecutor>() {
            @Mock
            public void executeDML(String sql) {
                inserts.add(sql);
            }
        };

        String accessKey = "FAKEACCESSKEY0000REPRO";
        String secretKey = "FAKE_SECRET_KEY_FOR_REPRO_ONLY";
        String definition = "INSERT INTO FILES('path' = 's3://repro-bucket/repro/', 'format' = 'csv', " +
                "'aws.s3.access_key' = '" + accessKey + "', 'aws.s3.secret_key' = '" + secretKey + "') SELECT 1 AS n";

        boolean oldMask = Config.enable_task_info_mask_credential;
        try {
            Config.enable_task_info_mask_credential = true;
            archiveOneRun("q1", definition);
            assertEquals(1, inserts.size());
            Assertions.assertFalse(inserts.get(0).contains(accessKey), inserts.get(0));
            Assertions.assertFalse(inserts.get(0).contains(secretKey), inserts.get(0));
            Assertions.assertTrue(inserts.get(0).contains("s3://repro-bucket/repro/"), inserts.get(0));
            Assertions.assertTrue(inserts.get(0).contains("***"), inserts.get(0));

            // With masking turned off the history keeps the raw definition, same as information_schema.task_runs.
            Config.enable_task_info_mask_credential = false;
            archiveOneRun("q2", definition);
            assertEquals(2, inserts.size());
            Assertions.assertTrue(inserts.get(1).contains(secretKey), inserts.get(1));
        } finally {
            Config.enable_task_info_mask_credential = oldMask;
        }
    }

    private static String tenantValues(int count) {
        Set<PListCell> cells = new LinkedHashSet<>();
        for (int i = 0; i < count; i++) {
            cells.add(new PListCell("tenant-" + i + ".com"));
        }
        return PListCell.batchSerialize(cells);
    }

    private static int totalOf(String partitionValues) {
        return JsonParser.parseString(partitionValues).getAsJsonObject().get("total").getAsInt();
    }

    @Test
    public void testArchiveShrinksListPartitionValues() {
        new MockUp<TableKeeper>() {
            @Mock
            public boolean isReady() {
                return true;
            }
        };
        List<String> inserts = Lists.newArrayList();
        new MockUp<SimpleExecutor>() {
            @Mock
            public void executeDML(String sql) {
                inserts.add(sql);
            }
        };

        TaskRunStatus batchRun = new TaskRunStatus();
        batchRun.setExpireTime(System.currentTimeMillis() + 10000);
        batchRun.setQueryId("q_batch");
        batchRun.setTaskName("mv-1");
        batchRun.setSource(Constants.TaskSource.MV);
        batchRun.setState(Constants.TaskRunState.SUCCESS);
        Map<String, String> properties = new HashMap<>();
        properties.put(TaskRun.PARTITION_VALUES, tenantValues(1000));
        properties.put(TaskRun.START_TASK_RUN_ID, "q_start");
        batchRun.setProperties(properties);
        MVTaskRunExtraMessage extraMessage = batchRun.getMvTaskRunExtraMessage();
        extraMessage.getExecuteOption().getTaskRunProperties().put(TaskRun.PARTITION_VALUES, tenantValues(1000));
        extraMessage.setNextPartitionValues(tenantValues(999));
        int jsonLengthBefore = batchRun.toJSON().length();

        TaskRunStatus shortRun = new TaskRunStatus();
        shortRun.setExpireTime(System.currentTimeMillis() + 10000);
        shortRun.setQueryId("q_short");
        shortRun.setTaskName("mv-2");
        shortRun.setSource(Constants.TaskSource.MV);
        shortRun.setState(Constants.TaskRunState.SUCCESS);
        String shortValues = tenantValues(3);
        shortRun.getMvTaskRunExtraMessage().setNextPartitionValues(shortValues);

        TaskRunHistory history = new TaskRunHistory();
        history.addHistory(batchRun);
        history.addHistory(shortRun);
        history.vacuum(true);

        assertEquals(1, inserts.size());
        assertEquals(1000, totalOf(batchRun.getProperties().get(TaskRun.PARTITION_VALUES)));
        assertEquals(1000, totalOf(extraMessage.getExecuteOption().getTaskRunProperties().get(TaskRun.PARTITION_VALUES)));
        assertEquals(999, totalOf(extraMessage.getNextPartitionValues()));
        assertEquals("q_start", batchRun.getProperties().get(TaskRun.START_TASK_RUN_ID));
        assertFalse(batchRun.isRefreshFinished());
        Assertions.assertTrue(batchRun.toJSON().length() * 10 < jsonLengthBefore,
                batchRun.toJSON().length() + " vs " + jsonLengthBefore);

        assertEquals(shortValues, shortRun.getMvTaskRunExtraMessage().getNextPartitionValues());
    }

    private static void archiveOneRun(String queryId, String definition) {
        TaskRunHistory history = new TaskRunHistory();
        TaskRunStatus run = new TaskRunStatus();
        run.setExpireTime(System.currentTimeMillis() + 10000);
        run.setQueryId(queryId);
        run.setTaskName("t_" + queryId);
        run.setState(Constants.TaskRunState.SUCCESS);
        run.setDefinition(definition);
        history.addHistory(run);
        history.vacuum(true);
    }

    private static TaskRunStatus makeStatus(String queryId, String taskName, String dbName,
                                            Constants.TaskRunState state) {
        TaskRunStatus status = new TaskRunStatus();
        status.setQueryId(queryId);
        status.setTaskName(taskName);
        status.setDbName(dbName);
        status.setState(state);
        status.setExpireTime(System.currentTimeMillis() + 60_000L);
        return status;
    }

    @Test
    public void testLookupHistoryByQueryId() {
        boolean oldArchive = Config.enable_task_history_archive;
        Config.enable_task_history_archive = false;
        try {
            TaskRunHistory history = new TaskRunHistory();
            history.addHistory(makeStatus("q1", "task_a", "db1", Constants.TaskRunState.SUCCESS));
            history.addHistory(makeStatus("q2", "task_a", "db1", Constants.TaskRunState.FAILED));
            history.addHistory(makeStatus("q3", "task_b", "db2", Constants.TaskRunState.SUCCESS));

            TGetTasksParams params = new TGetTasksParams();
            params.setQuery_id("q2");
            List<TaskRunStatus> res = history.lookupHistory(params);
            assertEquals(1, res.size());
            assertEquals("q2", res.get(0).getQueryId());

            params.setDb("db2");
            assertTrue(history.lookupHistory(params).isEmpty());

            TGetTasksParams unknown = new TGetTasksParams();
            unknown.setQuery_id("q_missing");
            assertTrue(history.lookupHistory(unknown).isEmpty());
        } finally {
            Config.enable_task_history_archive = oldArchive;
        }
    }

    @Test
    public void testLookupHistoryByTaskNameOrdering() {
        boolean oldArchive = Config.enable_task_history_archive;
        Config.enable_task_history_archive = false;
        try {
            TaskRunHistory history = new TaskRunHistory();
            history.addHistory(makeStatus("q1", "task_a", "db1", Constants.TaskRunState.SUCCESS));
            history.addHistory(makeStatus("q2", "task_b", "db1", Constants.TaskRunState.SUCCESS));
            history.addHistory(makeStatus("q3", "task_a", "db1", Constants.TaskRunState.FAILED));
            history.addHistory(makeStatus("q4", "task_a", "db1", Constants.TaskRunState.SUCCESS));

            TGetTasksParams params = new TGetTasksParams();
            params.setTask_name("task_a");
            List<TaskRunStatus> res = history.lookupHistory(params);
            assertEquals(3, res.size());
            assertEquals("q4", res.get(0).getQueryId());
            assertEquals("q3", res.get(1).getQueryId());
            assertEquals("q1", res.get(2).getQueryId());

            params.setState("FAILED");
            List<TaskRunStatus> failed = history.lookupHistory(params);
            assertEquals(1, failed.size());
            assertEquals("q3", failed.get(0).getQueryId());

            TGetTasksParams unknown = new TGetTasksParams();
            unknown.setTask_name("task_missing");
            assertTrue(history.lookupHistory(unknown).isEmpty());
        } finally {
            Config.enable_task_history_archive = oldArchive;
        }
    }

    @Test
    public void testLookupHistoryByTaskNamesAndLastJob() {
        boolean oldArchive = Config.enable_task_history_archive;
        Config.enable_task_history_archive = false;
        try {
            TaskRunHistory history = new TaskRunHistory();
            history.addHistory(makeStatus("q1", "task_a", "db1", Constants.TaskRunState.SUCCESS));
            history.addHistory(makeStatus("q2", "task_b", "db1", Constants.TaskRunState.SUCCESS));
            history.addHistory(makeStatus("q3", "task_a", "db1", Constants.TaskRunState.FAILED));
            history.addHistory(makeStatus("q4", "task_a", "db2", Constants.TaskRunState.SUCCESS));

            Set<String> taskNames = Sets.newHashSet("task_a");
            List<TaskRunStatus> byNames = history.lookupHistoryByTaskNames("db1", taskNames);
            assertEquals(2, byNames.size());
            assertEquals("q3", byNames.get(0).getQueryId());
            assertEquals("q1", byNames.get(1).getQueryId());

            List<TaskRunStatus> lastJob = history.lookupLastJobOfTasks("db1", taskNames);
            assertEquals(2, lastJob.size());
            assertEquals("q3", lastJob.get(0).getQueryId());
            assertEquals("q1", lastJob.get(1).getQueryId());

            List<TaskRunStatus> all = history.lookupHistoryByTaskNames(null, Collections.emptySet());
            assertEquals(4, all.size());
            assertEquals("q4", all.get(0).getQueryId());
        } finally {
            Config.enable_task_history_archive = oldArchive;
        }
    }

    @Test
    public void testRemoveTaskByQueryIdUpdatesSecondaryIndex() {
        boolean oldArchive = Config.enable_task_history_archive;
        Config.enable_task_history_archive = false;
        try {
            TaskRunHistory history = new TaskRunHistory();
            history.addHistory(makeStatus("q1", "task_a", "db1", Constants.TaskRunState.SUCCESS));
            history.addHistory(makeStatus("q2", "task_a", "db1", Constants.TaskRunState.FAILED));
            history.addHistory(makeStatus("q3", "task_b", "db1", Constants.TaskRunState.SUCCESS));

            history.removeTaskByQueryId("q1");
            assertEquals(2, history.getTaskRunCount());
            assertEquals("q2", history.getTaskByName("task_a").getQueryId());

            TGetTasksParams params = new TGetTasksParams();
            params.setTask_name("task_a");
            List<TaskRunStatus> remaining = history.lookupHistory(params);
            assertEquals(1, remaining.size());
            assertEquals("q2", remaining.get(0).getQueryId());

            history.removeTaskByQueryId("q2");
            assertEquals(1, history.getTaskRunCount());
            assertNull(history.getTaskByName("task_a"));
            assertTrue(history.lookupHistory(params).isEmpty());

            history.removeTaskByQueryId(null);
            history.removeTaskByQueryId("missing");
            assertEquals(1, history.getTaskRunCount());
        } finally {
            Config.enable_task_history_archive = oldArchive;
        }
    }

    @Test
    public void testForceGCUpdatesIndexes() {
        boolean oldArchive = Config.enable_task_history_archive;
        int originalMax = Config.task_runs_max_history_number;
        TaskRunHistory history = new TaskRunHistory();
        try {
            Config.enable_task_history_archive = false;
            for (int i = 0; i < 10; i++) {
                history.addHistory(makeStatus("q" + i, "task_" + (i % 3), "db1", Constants.TaskRunState.SUCCESS));
            }
            Config.task_runs_max_history_number = 4;
            history.forceGC();

            assertEquals(4, history.getTaskRunCount());
            List<TaskRunStatus> inMemory = history.getInMemoryHistory();
            assertEquals(4, inMemory.size());
            assertEquals("q9", inMemory.get(0).getQueryId());
            assertEquals("q8", inMemory.get(1).getQueryId());
            assertEquals("q7", inMemory.get(2).getQueryId());
            assertEquals("q6", inMemory.get(3).getQueryId());

            TGetTasksParams params = new TGetTasksParams();
            params.setTask_name("task_0");
            List<TaskRunStatus> task0Runs = history.lookupHistory(params);
            assertEquals(2, task0Runs.size());
            assertEquals("q9", task0Runs.get(0).getQueryId());
            assertEquals("q6", task0Runs.get(1).getQueryId());
        } finally {
            Config.task_runs_max_history_number = originalMax;
            Config.enable_task_history_archive = oldArchive;
        }
    }

    @Test
    public void testConcurrentReadersAndWriters() throws Exception {
        boolean oldArchive = Config.enable_task_history_archive;
        int oldMaxHistory = Config.task_runs_max_history_number;
        Config.enable_task_history_archive = false;
        Config.task_runs_max_history_number = 150;
        ExecutorService executor = Executors.newFixedThreadPool(7);
        try {
            TaskRunHistory history = new TaskRunHistory();
            for (int i = 0; i < 200; i++) {
                history.addHistory(makeStatus("init_" + i, "task_" + (i % 10), "db1", Constants.TaskRunState.SUCCESS));
            }

            int numReaders = 4;
            int numWriters = 2;
            AtomicBoolean stop = new AtomicBoolean(false);
            AtomicInteger nonEmptyLookups = new AtomicInteger(0);
            CountDownLatch startLatch = new CountDownLatch(1);
            List<Future<?>> futures = Lists.newArrayList();

            for (int r = 0; r < numReaders; r++) {
                final int readerId = r;
                futures.add(executor.submit(() -> {
                    startLatch.await();
                    for (int i = 0; i < 500 && !stop.get(); i++) {
                        String taskName = "task_" + ((readerId + i) % 10);
                        TGetTasksParams byName = new TGetTasksParams();
                        byName.setTask_name(taskName);
                        if (!history.lookupHistory(byName).isEmpty()) {
                            nonEmptyLookups.incrementAndGet();
                        }

                        TGetTasksParams byQid = new TGetTasksParams();
                        byQid.setQuery_id("init_" + (i % 200));
                        history.lookupHistory(byQid);

                        if (!history.lookupHistoryByTaskNames("db1", Sets.newHashSet(taskName)).isEmpty()) {
                            nonEmptyLookups.incrementAndGet();
                        }
                        history.getTaskRunCount();
                    }
                    return null;
                }));
            }

            for (int w = 0; w < numWriters; w++) {
                final int writerId = w;
                futures.add(executor.submit(() -> {
                    startLatch.await();
                    for (int i = 0; i < 300 && !stop.get(); i++) {
                        String qid = "w_" + writerId + "_" + i;
                        history.addHistory(makeStatus(qid, "task_" + (i % 10), "db1", Constants.TaskRunState.SUCCESS));
                        if (i % 5 == 0) {
                            history.removeTaskByQueryId("w_" + writerId + "_" + (i - 1));
                        }
                    }
                    return null;
                }));
            }

            futures.add(executor.submit(() -> {
                startLatch.await();
                for (int i = 0; i < 20 && !stop.get(); i++) {
                    history.vacuum(false);
                    history.forceGC();
                }
                return null;
            }));

            startLatch.countDown();
            for (Future<?> f : futures) {
                f.get(30, TimeUnit.SECONDS);
            }
            stop.set(true);

            assertTrue(nonEmptyLookups.get() > 0);
            List<TaskRunStatus> inMemory = history.getInMemoryHistory();
            assertFalse(inMemory.isEmpty());
            assertEquals(inMemory.size(), history.getTaskRunCount());

            Map<String, Integer> expectedCountByLowerName = new HashMap<>();
            for (TaskRunStatus status : inMemory) {
                String lowerName = status.getTaskName().toLowerCase(Locale.ROOT);
                expectedCountByLowerName.merge(lowerName, 1, Integer::sum);

                TGetTasksParams byQid = new TGetTasksParams();
                byQid.setQuery_id(status.getQueryId());
                List<TaskRunStatus> qidRes = history.lookupHistory(byQid);
                assertEquals(1, qidRes.size());
                assertEquals(status.getQueryId(), qidRes.get(0).getQueryId());
                Assertions.assertNotNull(history.getTaskByName(status.getTaskName()));
            }
            for (Map.Entry<String, Integer> entry : expectedCountByLowerName.entrySet()) {
                TGetTasksParams byName = new TGetTasksParams();
                byName.setTask_name(entry.getKey());
                assertEquals(entry.getValue().intValue(), history.lookupHistory(byName).size());
            }
        } finally {
            executor.shutdownNow();
            Config.enable_task_history_archive = oldArchive;
            Config.task_runs_max_history_number = oldMaxHistory;
        }
    }

    @Test
    public void testMixedCaseLookup() {
        boolean oldArchive = Config.enable_task_history_archive;
        Config.enable_task_history_archive = false;
        try {
            TaskRunHistory history = new TaskRunHistory();
            String qid = "550e8400-e29b-41d4-a716-446655440000";
            history.addHistory(makeStatus(qid, "DailyLoad", "db1", Constants.TaskRunState.SUCCESS));

            TGetTasksParams byUpperQid = new TGetTasksParams();
            byUpperQid.setQuery_id("550E8400-E29B-41D4-A716-446655440000");
            List<TaskRunStatus> qidRes = history.lookupHistory(byUpperQid);
            assertEquals(1, qidRes.size());
            assertEquals(qid, qidRes.get(0).getQueryId());

            TGetTasksParams byUpperTask = new TGetTasksParams();
            byUpperTask.setTask_name("DAILYLOAD");
            List<TaskRunStatus> taskRes = history.lookupHistory(byUpperTask);
            assertEquals(1, taskRes.size());
            assertEquals("DailyLoad", taskRes.get(0).getTaskName());

            TGetTasksParams byLowerTask = new TGetTasksParams();
            byLowerTask.setTask_name("dailyload");
            assertEquals(1, history.lookupHistory(byLowerTask).size());

            assertEquals(1, history.lookupHistoryByTaskNames("db1", Sets.newHashSet("DailyLoad")).size());
            assertEquals(0, history.lookupHistoryByTaskNames("db1", Sets.newHashSet("DAILYLOAD")).size());

            history.removeTaskByQueryId(qid);
            assertTrue(history.lookupHistory(byUpperQid).isEmpty());
            assertTrue(history.lookupHistory(byUpperTask).isEmpty());
        } finally {
            Config.enable_task_history_archive = oldArchive;
        }
    }

    @Test
    public void testBatchRemovalLinearTimeAndConsistency() {
        boolean oldArchive = Config.enable_task_history_archive;
        int originalMax = Config.task_runs_max_history_number;
        Config.enable_task_history_archive = false;
        try {
            TaskRunHistory history = new TaskRunHistory();
            int total = 10_000;
            for (int i = 0; i < total; i++) {
                history.addHistory(makeStatus("q_" + i, "hot_task", "db1", Constants.TaskRunState.SUCCESS));
            }
            history.addHistory(makeStatus("q_other", "other_task", "db1", Constants.TaskRunState.SUCCESS));

            Config.task_runs_max_history_number = 100;
            long startNs = System.nanoTime();
            history.forceGC();
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);

            assertTrue(elapsedMs < 5_000, "forceGC on 10,000 runs took too long: " + elapsedMs + "ms");
            assertEquals(100, history.getTaskRunCount());
            assertEquals("q_9999", history.getTaskByName("hot_task").getQueryId());
            assertEquals("q_other", history.getTaskByName("other_task").getQueryId());

            List<String> remainingHot = Lists.newArrayList();
            for (int i = total - 99; i < total; i++) {
                remainingHot.add("q_" + i);
            }
            history.replay(new ArchiveTaskRunsLog(remainingHot));
            assertEquals(1, history.getTaskRunCount());
            assertNull(history.getTaskByName("hot_task"));
            assertEquals("q_other", history.getTaskByName("other_task").getQueryId());
        } finally {
            Config.task_runs_max_history_number = originalMax;
            Config.enable_task_history_archive = oldArchive;
        }
    }

    @Test
    public void testAddHistoryOverwriteExistingQueryId() {
        boolean oldArchive = Config.enable_task_history_archive;
        Config.enable_task_history_archive = false;
        try {
            TaskRunHistory history = new TaskRunHistory();

            // Overwrite with a different taskName: old taskName index must be cleaned up.
            history.addHistory(makeStatus("q1", "task_old", "db1", Constants.TaskRunState.SUCCESS));
            history.addHistory(makeStatus("q1", "task_new", "db1", Constants.TaskRunState.FAILED));
            assertEquals(1, history.getTaskRunCount());
            assertNull(history.getTaskByName("task_old"));
            assertEquals("q1", history.getTaskByName("task_new").getQueryId());
            assertEquals(Constants.TaskRunState.FAILED, history.getTask("q1").getState());

            TGetTasksParams oldParams = new TGetTasksParams();
            oldParams.setTask_name("task_old");
            assertTrue(history.lookupHistory(oldParams).isEmpty());

            TGetTasksParams newParams = new TGetTasksParams();
            newParams.setTask_name("task_new");
            List<TaskRunStatus> newRes = history.lookupHistory(newParams);
            assertEquals(1, newRes.size());
            assertEquals(Constants.TaskRunState.FAILED, newRes.get(0).getState());

            // Overwrite with the same taskName: latest status is updated without leaving stale entries.
            history.addHistory(makeStatus("q1", "task_new", "db1", Constants.TaskRunState.SUCCESS));
            assertEquals(1, history.getTaskRunCount());
            assertEquals(Constants.TaskRunState.SUCCESS, history.getTaskByName("task_new").getState());
            assertEquals(1, history.lookupHistory(newParams).size());
            assertEquals(Constants.TaskRunState.SUCCESS, history.lookupHistory(newParams).get(0).getState());
        } finally {
            Config.enable_task_history_archive = oldArchive;
        }
    }

    @Test
    public void testCaseOnlyDifferingTaskNamesInBucket() {
        boolean oldArchive = Config.enable_task_history_archive;
        Config.enable_task_history_archive = false;
        try {
            TaskRunHistory history = new TaskRunHistory();
            history.addHistory(makeStatus("q_upper", "DailyLoad", "db1", Constants.TaskRunState.SUCCESS));
            history.addHistory(makeStatus("q_lower", "dailyload", "db1", Constants.TaskRunState.FAILED));

            assertEquals("q_upper", history.getTaskByName("DailyLoad").getQueryId());
            assertEquals("q_lower", history.getTaskByName("dailyload").getQueryId());

            TGetTasksParams params = new TGetTasksParams();
            params.setTask_name("DAILYLOAD");
            List<TaskRunStatus> both = history.lookupHistory(params);
            assertEquals(2, both.size());

            history.removeTaskByQueryId("q_upper");
            assertNull(history.getTaskByName("DailyLoad"));
            assertEquals("q_lower", history.getTaskByName("dailyload").getQueryId());

            List<TaskRunStatus> afterDelete = history.lookupHistory(params);
            assertEquals(1, afterDelete.size());
            assertEquals("q_lower", afterDelete.get(0).getQueryId());
        } finally {
            Config.enable_task_history_archive = oldArchive;
        }
    }

    @Test
    public void testRemoveExpiredRunsViaVacuum() {
        boolean oldArchive = Config.enable_task_history_archive;
        Config.enable_task_history_archive = false;
        try {
            TaskRunHistory history = new TaskRunHistory();
            long now = System.currentTimeMillis();

            TaskRunStatus expired = makeStatus("q_expired", "task_exp", "db1", Constants.TaskRunState.SUCCESS);
            expired.setExpireTime(now - 10_000L);
            history.addHistory(expired);

            TaskRunStatus active = makeStatus("q_active", "task_act", "db1", Constants.TaskRunState.SUCCESS);
            active.setExpireTime(now + 60_000L);
            history.addHistory(active);

            history.vacuum(false);

            assertEquals(1, history.getTaskRunCount());
            assertNull(history.getTask("q_expired"));
            assertNull(history.getTaskByName("task_exp"));
            assertEquals("q_active", history.getTask("q_active").getQueryId());
            assertEquals("q_active", history.getTaskByName("task_act").getQueryId());
        } finally {
            Config.enable_task_history_archive = oldArchive;
        }
    }

    @Test
    public void testAddHistoryNullQueryIdOverwriteAndGC() {
        boolean oldArchive = Config.enable_task_history_archive;
        int oldMaxHistory = Config.task_runs_max_history_number;
        Config.enable_task_history_archive = false;
        try {
            TaskRunHistory history = new TaskRunHistory();

            TaskRunStatus first = makeStatus(null, "task_null_1", "db1", Constants.TaskRunState.FAILED);
            history.addHistory(first);

            assertEquals(1, history.getTaskRunCount());
            assertEquals(first, history.getTaskByName("task_null_1"));
            TGetTasksParams p1 = new TGetTasksParams();
            p1.setTask_name("task_null_1");
            List<TaskRunStatus> r1 = history.lookupHistory(p1);
            assertEquals(1, r1.size());
            assertEquals(Constants.TaskRunState.FAILED, r1.get(0).getState());

            // Overwrite null queryId with a different task_name; old task_name must not leak.
            TaskRunStatus second = makeStatus(null, "task_null_2", "db1", Constants.TaskRunState.SUCCESS);
            history.addHistory(second);

            assertEquals(1, history.getTaskRunCount());
            assertNull(history.getTaskByName("task_null_1"));
            assertTrue(history.lookupHistory(p1).isEmpty());
            assertEquals(second, history.getTaskByName("task_null_2"));
            TGetTasksParams p2 = new TGetTasksParams();
            p2.setTask_name("task_null_2");
            List<TaskRunStatus> r2 = history.lookupHistory(p2);
            assertEquals(1, r2.size());
            assertEquals(Constants.TaskRunState.SUCCESS, r2.get(0).getState());

            // Add a newer non-null entry and forceGC() down to 1 so the null-keyed entry is evicted.
            TaskRunStatus newer = makeStatus("q_newer", "task_newer", "db1", Constants.TaskRunState.SUCCESS);
            history.addHistory(newer);
            Config.task_runs_max_history_number = 1;
            history.forceGC();

            assertEquals(1, history.getTaskRunCount());
            assertNull(history.getTaskByName("task_null_2"));
            assertTrue(history.lookupHistory(p2).isEmpty());
            assertEquals(newer, history.getTaskByName("task_newer"));
        } finally {
            Config.task_runs_max_history_number = oldMaxHistory;
            Config.enable_task_history_archive = oldArchive;
        }
    }

    @Test
    public void testCaseOnlyCollidingQueryIds() {
        boolean oldArchive = Config.enable_task_history_archive;
        Config.enable_task_history_archive = false;
        try {
            TaskRunHistory history = new TaskRunHistory();
            history.addHistory(makeStatus("qid_Alpha", "task_1", "db1", Constants.TaskRunState.SUCCESS));
            history.addHistory(makeStatus("QID_ALPHA", "task_2", "db2", Constants.TaskRunState.FAILED));

            TGetTasksParams byQid = new TGetTasksParams();
            byQid.setQuery_id("qid_alpha");
            List<TaskRunStatus> both = history.lookupHistory(byQid);
            assertEquals(2, both.size());
            assertEquals("QID_ALPHA", both.get(0).getQueryId());
            assertEquals("qid_Alpha", both.get(1).getQueryId());

            TGetTasksParams combinedDb = new TGetTasksParams();
            combinedDb.setQuery_id("qid_alpha");
            combinedDb.setDb("db1");
            List<TaskRunStatus> db1Only = history.lookupHistory(combinedDb);
            assertEquals(1, db1Only.size());
            assertEquals("qid_Alpha", db1Only.get(0).getQueryId());

            TGetTasksParams combinedState = new TGetTasksParams();
            combinedState.setQuery_id("qid_alpha");
            combinedState.setState("FAILED");
            List<TaskRunStatus> failedOnly = history.lookupHistory(combinedState);
            assertEquals(1, failedOnly.size());
            assertEquals("QID_ALPHA", failedOnly.get(0).getQueryId());

            history.removeTaskByQueryId("QID_ALPHA");
            assertNull(history.getTask("QID_ALPHA"));
            assertEquals("qid_Alpha", history.getTask("qid_Alpha").getQueryId());

            List<TaskRunStatus> remaining = history.lookupHistory(byQid);
            assertEquals(1, remaining.size());
            assertEquals("qid_Alpha", remaining.get(0).getQueryId());

            history.removeTaskByQueryId("qid_Alpha");
            assertTrue(history.lookupHistory(byQid).isEmpty());
        } finally {
            Config.enable_task_history_archive = oldArchive;
        }
    }

    @Test
    public void testNonAsciiUnicodeIgnoreCaseLookup() {
        boolean oldArchive = Config.enable_task_history_archive;
        Config.enable_task_history_archive = false;
        try {
            assertNull(TaskRunHistory.normalizeIgnoreCaseKey(null));

            String sigmaUpper = "task_" + (char) 0x03A3;
            String sigmaLower = "task_" + (char) 0x03C3;
            String sigmaFinal = "task_" + (char) 0x03C2;
            String dottedI = "task_" + (char) 0x0130;
            String longSQueryId = "qid_" + (char) 0x017F;

            assertTrue(sigmaUpper.equalsIgnoreCase(sigmaLower));
            assertTrue(sigmaUpper.equalsIgnoreCase(sigmaFinal));
            assertTrue(dottedI.equalsIgnoreCase("task_i"));
            assertTrue(longSQueryId.equalsIgnoreCase("qid_s"));

            assertEquals(TaskRunHistory.normalizeIgnoreCaseKey(sigmaUpper),
                    TaskRunHistory.normalizeIgnoreCaseKey(sigmaLower));
            assertEquals(TaskRunHistory.normalizeIgnoreCaseKey(sigmaUpper),
                    TaskRunHistory.normalizeIgnoreCaseKey(sigmaFinal));
            assertEquals(TaskRunHistory.normalizeIgnoreCaseKey(dottedI),
                    TaskRunHistory.normalizeIgnoreCaseKey("task_i"));
            assertEquals(TaskRunHistory.normalizeIgnoreCaseKey(longSQueryId),
                    TaskRunHistory.normalizeIgnoreCaseKey("qid_s"));

            TaskRunHistory history = new TaskRunHistory();
            history.addHistory(makeStatus("q_sigma", sigmaUpper, "db1", Constants.TaskRunState.SUCCESS));
            history.addHistory(makeStatus("q_dotted", dottedI, "db1", Constants.TaskRunState.SUCCESS));
            history.addHistory(makeStatus(longSQueryId, "task_long_s", "db1", Constants.TaskRunState.SUCCESS));

            TGetTasksParams bySigmaLower = new TGetTasksParams();
            bySigmaLower.setTask_name(sigmaLower);
            List<TaskRunStatus> sigmaRes = history.lookupHistory(bySigmaLower);
            assertEquals(1, sigmaRes.size());
            assertEquals("q_sigma", sigmaRes.get(0).getQueryId());

            TGetTasksParams bySigmaFinal = new TGetTasksParams();
            bySigmaFinal.setTask_name(sigmaFinal);
            assertEquals(1, history.lookupHistory(bySigmaFinal).size());

            TGetTasksParams byAsciiI = new TGetTasksParams();
            byAsciiI.setTask_name("task_i");
            List<TaskRunStatus> dottedRes = history.lookupHistory(byAsciiI);
            assertEquals(1, dottedRes.size());
            assertEquals("q_dotted", dottedRes.get(0).getQueryId());

            TGetTasksParams byAsciiS = new TGetTasksParams();
            byAsciiS.setQuery_id("qid_s");
            List<TaskRunStatus> longSRes = history.lookupHistory(byAsciiS);
            assertEquals(1, longSRes.size());
            assertEquals(longSQueryId, longSRes.get(0).getQueryId());

            history.removeTaskByQueryId("q_sigma");
            history.removeTaskByQueryId("q_dotted");
            history.removeTaskByQueryId(longSQueryId);
            assertTrue(history.lookupHistory(bySigmaLower).isEmpty());
            assertTrue(history.lookupHistory(byAsciiI).isEmpty());
            assertTrue(history.lookupHistory(byAsciiS).isEmpty());
        } finally {
            Config.enable_task_history_archive = oldArchive;
        }
    }
}
