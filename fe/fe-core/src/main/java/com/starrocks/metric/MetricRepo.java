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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/metric/MetricRepo.java

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.metric;

import com.codahale.metrics.Histogram;
import com.codahale.metrics.MetricRegistry;
import com.codahale.metrics.SlidingTimeWindowArrayReservoir;
import com.github.benmanes.caffeine.cache.LoadingCache;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.starrocks.alter.AlterJobMgr;
import com.starrocks.alter.AlterJobV2;
import com.starrocks.alter.AlterMetricRegistry;
import com.starrocks.alter.reshard.TabletReshardJob;
import com.starrocks.alter.reshard.TabletReshardJobMgr;
import com.starrocks.authorization.ranger.RangerAccessController;
import com.starrocks.backup.AbstractJob;
import com.starrocks.backup.BackupJob;
import com.starrocks.backup.RestoreJob;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TabletInvertedIndex;
import com.starrocks.clone.BalanceStat;
import com.starrocks.clone.TabletSchedCtx;
import com.starrocks.clone.TabletSchedulerStat;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.ThreadPoolManager;
import com.starrocks.common.ThriftServer;
import com.starrocks.common.Version;
import com.starrocks.common.util.KafkaUtil;
import com.starrocks.common.util.NetUtils;
import com.starrocks.http.HttpMetricRegistry;
import com.starrocks.http.rest.MetricsAction;
import com.starrocks.journal.JournalType;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.load.EtlJobType;
import com.starrocks.load.batchwrite.MergeCommitMetricRegistry;
import com.starrocks.load.loadv2.JobState;
import com.starrocks.load.loadv2.LoadMgr;
import com.starrocks.load.routineload.KafkaProgress;
import com.starrocks.load.routineload.KafkaRoutineLoadJob;
import com.starrocks.load.routineload.RoutineLoadJob;
import com.starrocks.load.routineload.RoutineLoadMgr;
import com.starrocks.memory.MemoryUsageTracker;
import com.starrocks.memory.ProcessMemoryStats;
import com.starrocks.metric.Metric.MetricType;
import com.starrocks.metric.Metric.MetricUnit;
import com.starrocks.monitor.jvm.JvmStatCollector;
import com.starrocks.monitor.jvm.JvmStats;
import com.starrocks.proto.PKafkaOffsetProxyRequest;
import com.starrocks.proto.PKafkaOffsetProxyResult;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.scheduler.slot.BaseSlotManager;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.service.ExecuteEnv;
import com.starrocks.sql.optimizer.statistics.CacheDictManager;
import com.starrocks.sql.optimizer.statistics.CachedStatisticStorage;
import com.starrocks.sql.optimizer.statistics.IDictManager;
import com.starrocks.staros.StarMgrServer;
import com.starrocks.system.Backend;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.Frontend;
import com.starrocks.system.SystemInfoService;
import com.starrocks.transaction.DatabaseTransactionMgr;
import com.starrocks.transaction.TransactionMetricRegistry;
import com.starrocks.warehouse.cngroup.CRAcquireContext;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.stream.Collectors;
import javax.management.Attribute;
import javax.management.AttributeList;
import javax.management.MBeanServer;
import javax.management.ObjectName;

public final class MetricRepo {
    private static final Logger LOG = LogManager.getLogger(MetricRepo.class);

    private static final MetricRegistry METRIC_REGISTER = new MetricRegistry();
    private static final StarRocksMetricRegistry STARROCKS_METRIC_REGISTER = new StarRocksMetricRegistry();

    public static volatile boolean hasInit = false;
    public static final SystemMetrics SYSTEM_METRICS = new SystemMetrics();
    // Read once at the start of every scrape, in updateMetrics(), so that the bytes and the ratio of one
    // scrape come from the same reading: heap_actual_size_bytes with heap_memory_ratio, and
    // process_memory_bytes with process_memory_ratio.
    private static volatile ProcessMemoryStats.Usage heapUsage = ProcessMemoryStats.getInstance().getHeapUsage();
    private static volatile ProcessMemoryStats.Usage processUsage = ProcessMemoryStats.getInstance().getProcessUsage();

    public static final String TABLET_NUM = "tablet_num";
    public static final String TABLET_MAX_COMPACTION_SCORE = "tablet_max_compaction_score";
    public static final String HEAP_ACTUAL_SIZE_BYTES = "heap_actual_size_bytes";
    public static final String HEAP_MEMORY_RATIO = "heap_memory_ratio";
    public static final String PROCESS_MEMORY_BYTES = "process_memory_bytes";
    public static final String PROCESS_MEMORY_RATIO = "process_memory_ratio";
    private static final String ICEBERG_TIME_TRAVEL_QUERY_TOTAL_METRIC_NAME = "iceberg_time_travel_query_total";
    private static final String ICEBERG_TIME_TRAVEL_QUERY_TOTAL_METRIC_DESC = "total iceberg time travel query";
    private static final String PLAN_ADVISOR_GUIDE_GENERATED_TOTAL_METRIC_NAME = "plan_advisor_guide_generated_total";
    private static final String PLAN_ADVISOR_GUIDE_GENERATED_TOTAL_METRIC_DESC =
            "total generated plan advisor guides";
    private static final String PLAN_ADVISOR_GUIDE_APPLIED_TOTAL_METRIC_NAME = "plan_advisor_guide_applied_total";
    private static final String PLAN_ADVISOR_GUIDE_APPLIED_TOTAL_METRIC_DESC =
            "total applied plan advisor guides";
    private static final String PLAN_ADVISOR_OPTIMIZATION_DURATION_MS_TOTAL_METRIC_NAME =
            "plan_advisor_optimization_duration_ms_total";
    private static final String PLAN_ADVISOR_OPTIMIZATION_DURATION_MS_TOTAL_METRIC_DESC =
            "total execution time saved by plan advisor in milliseconds";

    private static final String SPM_BASELINE_COUNT_METRIC_NAME = "spm_baseline_count";
    private static final String SPM_REWRITE_TOTAL_METRIC_NAME = "spm_rewrite_total";
    private static final String SPM_CAPTURE_CANDIDATE_TOTAL_METRIC_NAME = "spm_capture_candidate_total";

    public static LongCounterMetric COUNTER_REQUEST_ALL;
    public static LongCounterMetric COUNTER_QUERY_ALL;
    public static LongCounterMetric COUNTER_QUERY_ERR;
    public static LongCounterMetric COUNTER_QUERY_TIMEOUT;
    public static LongCounterMetric COUNTER_QUERY_SUCCESS;
    public static LongCounterMetric COUNTER_SLOW_QUERY;
    public static LongCounterMetric COUNTER_ICEBERG_TIME_TRAVEL_QUERY_TOTAL;
    public static LongCounterMetric COUNTER_PLAN_ADVISOR_OPTIMIZATION_DURATION_MS_TOTAL;
    public static LongCounterMetric COUNTER_QUERY_QUEUE_PENDING;
    public static LongCounterMetric COUNTER_QUERY_QUEUE_TOTAL;
    public static LongCounterMetric COUNTER_QUERY_QUEUE_TIMEOUT;

    public static LongCounterMetric COUNTER_QUERY_QUEUE_SLOT_PENDING;
    public static LongCounterMetric COUNTER_QUERY_QUEUE_SLOT_RUNNING;

    public static LongCounterMetric COUNTER_QUERY_ANALYSIS_ERR;
    public static LongCounterMetric COUNTER_QUERY_INTERNAL_ERR;

    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_SPM_REWRITE_TOTAL =
            new MetricWithLabelGroup<>("result",
                    () -> new LongCounterMetric(SPM_REWRITE_TOTAL_METRIC_NAME, MetricUnit.REQUESTS,
                            "total SPM rewrite attempts by result"));
    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_MV_GLOBAL_QUERY_REWRITE =
            new MetricWithLabelGroup<>("state",
                    () -> new LongCounterMetric("mv_global_query_rewrite_queries_total", MetricUnit.REQUESTS,
                            "queries by materialized view rewrite outcome (HIT/NO_HIT/DISABLED)"));
    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_MV_GLOBAL_REFRESH_JOBS =
            new MetricWithLabelGroup<>("warehouse_name",
                    () -> new LongCounterMetric("mv_global_refresh_jobs_total", MetricUnit.REQUESTS,
                            "total materialized view refresh jobs across all materialized views by warehouse"));
    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_MV_GLOBAL_REFRESH_SUCCESS_JOBS =
            new MetricWithLabelGroup<>("warehouse_name",
                    () -> new LongCounterMetric("mv_global_refresh_success_jobs_total", MetricUnit.REQUESTS,
                            "total successful materialized view refresh jobs by warehouse"));
    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_MV_GLOBAL_REFRESH_FAILED_JOBS =
            new MetricWithLabelGroup<>("warehouse_name",
                    () -> new LongCounterMetric("mv_global_refresh_failed_jobs_total", MetricUnit.REQUESTS,
                            "total failed materialized view refresh jobs by warehouse"));
    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_SPM_CAPTURE_CANDIDATE_TOTAL =
            new MetricWithLabelGroup<>("result",
                    () -> new LongCounterMetric(SPM_CAPTURE_CANDIDATE_TOTAL_METRIC_NAME, MetricUnit.REQUESTS,
                            "total SPM auto-capture candidate processing results"));
    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_PLAN_ADVISOR_GUIDE_GENERATED_TOTAL =
            new MetricWithLabelGroup<>("operator_type",
                    () -> new LongCounterMetric(PLAN_ADVISOR_GUIDE_GENERATED_TOTAL_METRIC_NAME, MetricUnit.REQUESTS,
                            PLAN_ADVISOR_GUIDE_GENERATED_TOTAL_METRIC_DESC));
    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_PLAN_ADVISOR_GUIDE_APPLIED_TOTAL =
            new MetricWithLabelGroup<>("operator_type",
                    () -> new LongCounterMetric(PLAN_ADVISOR_GUIDE_APPLIED_TOTAL_METRIC_NAME, MetricUnit.REQUESTS,
                            PLAN_ADVISOR_GUIDE_APPLIED_TOTAL_METRIC_DESC));

    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_ICEBERG_TIME_TRAVEL_QUERY_TOTAL_BY_TYPE =
            new MetricWithLabelGroup<>("time_travel_type",
                    () -> new LongCounterMetric(ICEBERG_TIME_TRAVEL_QUERY_TOTAL_METRIC_NAME, MetricUnit.REQUESTS,
                            ICEBERG_TIME_TRAVEL_QUERY_TOTAL_METRIC_DESC));

    // Per-catalog-type query counters
    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_CATALOG_QUERY_TOTAL =
            new MetricWithLabelGroup<>("catalog_type",
                    () -> new LongCounterMetric("catalog_query_total", MetricUnit.REQUESTS,
                            "total query by catalog type"));

    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_CATALOG_QUERY_SUCCESS =
            new MetricWithLabelGroup<>("catalog_type",
                    () -> new LongCounterMetric("catalog_query_success", MetricUnit.REQUESTS,
                            "total success query by catalog type"));

    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_CATALOG_QUERY_ERR =
            new MetricWithLabelGroup<>("catalog_type",
                    () -> new LongCounterMetric("catalog_query_err", MetricUnit.REQUESTS,
                            "total error query by catalog type"));

    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_CATALOG_QUERY_TIMEOUT =
            new MetricWithLabelGroup<>("catalog_type",
                    () -> new LongCounterMetric("catalog_query_timeout", MetricUnit.REQUESTS,
                            "total timeout query by catalog type"));

    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_CATALOG_QUERY_ANALYSIS_ERR =
            new MetricWithLabelGroup<>("catalog_type",
                    () -> new LongCounterMetric("catalog_query_analysis_err", MetricUnit.REQUESTS,
                            "total analysis error query by catalog type"));

    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_CATALOG_QUERY_INTERNAL_ERR =
            new MetricWithLabelGroup<>("catalog_type",
                    () -> new LongCounterMetric("catalog_query_internal_err", MetricUnit.REQUESTS,
                            "total internal error query by catalog type"));

    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_CATALOG_SLOW_QUERY =
            new MetricWithLabelGroup<>("catalog_type",
                    () -> new LongCounterMetric("catalog_slow_query", MetricUnit.REQUESTS,
                            "total slow query by catalog type"));

    // Authentication observability: HTTP Bearer does a full authentication on every request, so
    // these track auth volume and failures. Two independent labels rather than one flattened value:
    // `channel` is which way the credential came in (mysql / http / arrow_flight / thrift_load /
    // thrift_gateway) and `kind` is how it had to be read (mysql_handshake / plain_password /
    // bearer_token). Keeping them apart is what lets an alert sum by one dimension - "is HTTP
    // failing or is it Arrow Flight" and "is Bearer healthy overall" are different questions.
    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_AUTH_SUCCESS =
            new MetricWithLabelGroup<>("channel", "kind",
                    () -> new LongCounterMetric("authentication_success_total", MetricUnit.REQUESTS,
                            "total successful authentications by access channel and credential kind"));
    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_AUTH_FAILURE =
            new MetricWithLabelGroup<>("channel", "kind",
                    () -> new LongCounterMetric("authentication_failure_total", MetricUnit.REQUESTS,
                            "total failed authentications by access channel and credential kind"));
    // Failure detail lives in its own metric, not as a third label on the counters above: a reason
    // only exists for a failure, and folding it in would leave every success carrying an empty one.
    // This is also the only place the reason is visible - the HTTP response deliberately says
    // nothing beyond "invalid_token".
    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_AUTH_FAILURE_REASON =
            new MetricWithLabelGroup<>("reason",
                    () -> new LongCounterMetric("authentication_failure_reason_total", MetricUnit.REQUESTS,
                            "total failed authentications by failure reason"));
    // JWKS health, taken at the HTTP fetch itself (JwkMgr's resource retriever): one sample and one
    // increment per fetch, whatever triggered it - a cache miss, a background refresh-ahead, an
    // unknown kid, a retry. Not derived from the Nimbus refresh events on purpose: a background
    // refresh raises both the caching layer's RefreshCompleted and the scheduler's
    // ScheduledRefreshCompleted, and an outage answered from stale keys raises OutageEvent and
    // RefreshCompleted together, so counting events either double-counts or calls a failed fetch a
    // success.
    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_JWKS_REFRESH =
            new MetricWithLabelGroup<>("result",
                    () -> new LongCounterMetric("jwks_refresh_total", MetricUnit.REQUESTS,
                            "total JWKS fetches from the identity provider by result"));
    public static final Histogram HISTO_JWKS_FETCH_LATENCY_MS =
            METRIC_REGISTER.histogram(MetricRegistry.name("jwks_fetch_latency_ms"));

    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_QUERY_QUEUE_CATEGORY_SLOT_PENDING =
            new MetricWithLabelGroup<>("category",
                    () -> new LongCounterMetric("query_queue_v2_category_pending_slots", MetricUnit.REQUESTS,
                            "the number of current pending slots for each category"));
    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_QUERY_QUEUE_CATEGORY_SLOT_RUNNING =
            new MetricWithLabelGroup<>("category",
                    () -> new LongCounterMetric("query_queue_v2_category_running_slots", MetricUnit.REQUESTS,
                            "the number of current running slots for each category"));
    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_QUERY_QUEUE_CATEGORY_SLOT_ALLOCATED_TOTAL =
            new MetricWithLabelGroup<>("category",
                    () -> new LongCounterMetric("query_queue_v2_category_total_allocated_slots", MetricUnit.REQUESTS,
                            "the accumulated value of allocated slots for each category"));
    public static final MetricWithLabelGroup<GaugeMetricImpl<Integer>> GAUGE_QUERY_QUEUE_CATEGORY_WEIGHT =
            new MetricWithLabelGroup<>("category",
                    () -> new GaugeMetricImpl<>("query_queue_v2_category_weight", MetricUnit.REQUESTS,
                            "the weight of each category"));
    public static final MetricWithLabelGroup<GaugeMetricImpl<Integer>> GAUGE_QUERY_QUEUE_CATEGORY_SLOT_MIN_SLOTS =
            new MetricWithLabelGroup<>("category",
                    () -> new GaugeMetricImpl<>("query_queue_v2_category_min_slots", MetricUnit.REQUESTS,
                            "the min slots of each category"));
    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_QUERY_QUEUE_CATEGORY_SLOT_STATE =
            new MetricWithLabelGroup<>("category",
                    () -> new LongCounterMetric("query_queue_v2_category_state", MetricUnit.REQUESTS,
                            "the current state of each category"));
    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_ICEBERG_METADATA_TABLE_QUERY_TOTAL =
            new MetricWithLabelGroup<>("metadata_table",
                    () -> new LongCounterMetric("iceberg_metadata_table_query_total", MetricUnit.REQUESTS,
                            "the total number of iceberg metadata table queries by metadata table"));


    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_RUNNING_STATS_COLLECT_JOB =
            new MetricWithLabelGroup<>("type",
                    () -> new LongCounterMetric("running_stats_collect_job", MetricUnit.REQUESTS,
                            "the number of running statistics collect jobs"));
    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_TOTAL_STATS_COLLECT_JOB =
            new MetricWithLabelGroup<>("type",
                    () -> new LongCounterMetric("total_stats_collect_job", MetricUnit.REQUESTS,
                            "the number of total statistics collect jobs"));
    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_FAILED_STATS_COLLECT_JOB =
            new MetricWithLabelGroup<>("type",
                    () -> new LongCounterMetric("failed_stats_collect_job", MetricUnit.REQUESTS,
                            "the number of failed statistics collect jobs"));

    public static final LongCounterMetric COUNTER_PUBLISH_VERSION_DAEMON_LOOP =
            new LongCounterMetric("publish_version_daemon_loop_total",
                    MetricUnit.OPERATIONS, "counter of publish version daemon loop runs");

    public static final LongCounterMetric COUNTER_LAKE_PUBLISH_BATCH_RETRY =
            new LongCounterMetric("lake_publish_batch_retry_total", MetricUnit.OPERATIONS,
                    "counter of lake publish batches whose first txn was already sent by an earlier attempt");

    public static final LongCounterMetric SYNC_STATS_LOAD_BUDGET_EXHAUSTED_TOTAL =
            new LongCounterMetric("sync_stats_load_budget_exhausted_total", Metric.MetricUnit.OPERATIONS,
                    "Times we have exhausted the budget");

    /**
     * Histogram tracking the lock held time (in milliseconds) when slow locks are detected.
     * Updated when lock hold time exceeds the slow_lock_threshold_ms configuration.
     * NOTE:
     * This metric may not accurately reflect the lock held time under high contention, because the metric will
     * be updated once the wait time exceeds the threshold, but the held time may continue to increase until the
     * owner completes its operation and releases the lock.
     * The good thing is that this metric can still be updated even deadlock happens.
     * Sample Prometheus alert rules in runbook:
     * - alert: SlowLockHeldTimeHigh
     *   expr: starrocks_fe_slow_lock_held_time_ms{quantile="0.99"} > 300000
     *   for: 5m
     */
    public static final Histogram HISTO_SLOW_LOCK_HELD_TIME_MS =
            METRIC_REGISTER.histogram(MetricRegistry.name("slow_lock_held_time_ms"),
                    SlideWindowHistogramCreator.INSTANCE);
    /**
     * Histogram tracking the lock wait time (in milliseconds) when slow locks are detected.
     * Uses a 1-minute sliding time window reservoir to track recent slow lock behavior.
     * Updated when lock wait time exceeds the slow_lock_threshold_ms configuration.
     * NOTE:
     * This metric can accurately track the lock wait time. However, this metric can't be updated
     * when deadlock happens, hence it can't be used to detect deadlock situations.
     */
    public static final Histogram HISTO_SLOW_LOCK_WAIT_TIME_MS =
            METRIC_REGISTER.histogram(MetricRegistry.name("slow_lock_wait_time_ms"),
                    SlideWindowHistogramCreator.INSTANCE);

    public static LongCounterMetric COUNTER_SQL_BLOCK_HIT_COUNT;

    public static LongCounterMetric COUNTER_UNFINISHED_BACKUP_JOB;
    public static LongCounterMetric COUNTER_BACKUP_SNAPSHOT_CLEAN_SUCCESS;
    public static LongCounterMetric COUNTER_BACKUP_SNAPSHOT_CLEAN_FAILED;
    public static LongCounterMetric COUNTER_UNFINISHED_RESTORE_JOB;

    public static LongCounterMetric COUNTER_LOAD_ADD;
    public static LongCounterMetric COUNTER_LOAD_FINISHED;
    public static LongCounterMetric COUNTER_EDIT_LOG_WRITE;
    public static LongCounterMetric COUNTER_EDIT_LOG_READ;
    public static LongCounterMetric COUNTER_EDIT_LOG_SIZE_BYTES;
    private static final Map<JournalType, RetainedJournalState> RETAINED_JOURNAL_STATES = Map.of(
            JournalType.FE_META, new RetainedJournalState(),
            JournalType.STAR_MGR, new RetainedJournalState());
    public static LongCounterMetric COUNTER_IMAGE_WRITE;
    public static LongCounterMetric COUNTER_IMAGE_PUSH;
    public static LeaderAwareCounterMetricLong COUNTER_TXN_REJECT;
    public static LeaderAwareCounterMetricLong COUNTER_TXN_BEGIN;
    public static LeaderAwareCounterMetricLong COUNTER_TXN_FAILED;
    public static LeaderAwareCounterMetricLong COUNTER_TXN_SUCCESS;
    public static LeaderAwareCounterMetricLong COUNTER_LAKE_COMPACTION_SUCCESS;
    public static LeaderAwareCounterMetricLong COUNTER_LAKE_COMPACTION_PARTIAL_SUCCESS;
    public static LeaderAwareCounterMetricLong COUNTER_LAKE_COMPACTION_FAILED;
    public static LeaderAwareGaugeMetric<Long> GAUGE_LAKE_COMPACTION_RUNNING;
    public static LeaderAwareGaugeMetric<Long> GAUGE_LAKE_COMPACTION_RUNNING_TASKS;
<<<<<<< HEAD
=======
    public static SettableLeaderAwareGaugeMetricLong
            GAUGE_LAKE_COMPACTION_PARTITION_MAX_CONSECUTIVE_ABNORMAL_COUNT;
    // Number of finished transactions evicted purely by count (label_keep_max_num) before reaching
    // label_keep_max_second. A sustained non-zero rate means finished-txn history is being purged by
    // age-ignoring count pressure, which can break connector re-commit after a savepoint/resume.
    public static LeaderAwareCounterMetricLong COUNTER_TXN_COUNT_EVICTION;
    // Number of times a re-commit/probe of an already-evicted transaction was answered from the
    // terminal-state cache instead of failing with "transaction not found".
    public static LeaderAwareCounterMetricLong COUNTER_TXN_TERMINAL_CACHE_HIT;
    // Number of terminal outcomes the terminal-state cache dropped to stay within its cap while they
    // were still younger than label_keep_max_second.
    public static LeaderAwareCounterMetricLong COUNTER_TXN_TERMINAL_CACHE_CAPACITY_EVICTION;
    // Number of failures while cleaning up finished transactions: one for each transaction that could not be
    // cleaned, and one for each database whose cleanup round was aborted. Every FE cleans its own copy of the
    // transactions and reports its own failures, so this is not a leader-aware metric.
    public static LongCounterMetric COUNTER_TXN_CLEANUP_FAILED;
>>>>>>> fdd0953cc28... [Enhancement] Keep cleaning finished transactions when one of them fails (#72523)
    public static LongCounterMetric COUNTER_ROUTINE_LOAD_ROWS;
    public static LongCounterMetric COUNTER_ROUTINE_LOAD_RECEIVED_BYTES;
    public static LongCounterMetric COUNTER_ROUTINE_LOAD_ERROR_ROWS;
    public static LongCounterMetric COUNTER_ROUTINE_LOAD_PAUSED;
    public static LongCounterMetric COUNTER_ROUTINE_LOAD_COORDINATED_ROUNDS;
    public static LongCounterMetric COUNTER_ROUTINE_LOAD_CLASSIC_ROUNDS;
    public static LongCounterMetric COUNTER_ROUTINE_LOAD_ROUND_BACKOFFS;
    public static LongCounterMetric COUNTER_SHORTCIRCUIT_QUERY;
    public static LongCounterMetric COUNTER_SHORTCIRCUIT_RPC;
    public static LongCounterMetric COUNTER_BACKEND_SERVICE_RPC;
    public static LongCounterMetric COUNTER_LAKE_SERVICE_RPC;
    public static LongCounterMetric COUNTER_BRPC_EXEC_PLAN_FRAGMENT;
    public static LongCounterMetric COUNTER_BRPC_EXEC_PLAN_FRAGMENT_ERROR;

    // count file number and total size vacuumed for cloud native
    public static LongCounterMetric COUNTER_VACUUM_FILES_NUMBER;
    public static LongCounterMetric COUNTER_VACUUM_FILES_BYTES;

    // tablet reshard metrics
    public static LongCounterMetric COUNTER_TABLET_RESHARD_SPLIT_JOB_TOTAL;
    public static LongCounterMetric COUNTER_TABLET_RESHARD_MERGE_JOB_TOTAL;
    public static LongCounterMetric COUNTER_TABLET_RESHARD_SPLIT_JOB_FINISHED;
    public static LongCounterMetric COUNTER_TABLET_RESHARD_MERGE_JOB_FINISHED;
    public static LongCounterMetric COUNTER_TABLET_RESHARD_SPLIT_JOB_ABORTED;
    public static LongCounterMetric COUNTER_TABLET_RESHARD_MERGE_JOB_ABORTED;
    // A reshard publish is retried until it succeeds (its transaction is already committed, so there is
    // no rollback path), which means a deterministic failure never shows up as an aborted job. This
    // counter is the only signal that a reshard job is stuck retrying, so alert on its rate.
    public static LongCounterMetric COUNTER_TABLET_RESHARD_PUBLISH_FAILED;
    public static LongCounterMetric COUNTER_TABLET_RESHARD_MERGE_CANDIDATE_BLOCKED;

    // Sample-Based Tablet Pre-Split metrics. The coordinator wires the eligibility-skip,
    // post-submit hard-cap, load-abort counters and the two wait-time histograms. The
    // sampler/tier/boundaries counters are wired by the production PreSplitPipeline
    // implementation that ships with the load-integration commits.
    public static LongCounterMetric COUNTER_TABLET_PRE_SPLIT_POST_SUBMIT_HARD_CAP;
    public static LongCounterMetric COUNTER_TABLET_PRE_SPLIT_LOAD_ABORT;
    public static LongCounterMetric COUNTER_TABLET_PRE_SPLIT_SAMPLER_INVOCATIONS;
    public static LongCounterMetric COUNTER_TABLET_PRE_SPLIT_PARTITIONS_CAPPED;
    public static LongCounterMetric COUNTER_TABLET_PRE_SPLIT_PARTITIONS_TOTAL;
    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_TABLET_PRE_SPLIT_PRE_CREATE =
            new MetricWithLabelGroup<>("result",
                    () -> new LongCounterMetric("tablet_pre_split_pre_create",
                            MetricUnit.REQUESTS,
                            "total multi-partition pre-create attempts by result "
                                    + "(succeeded|failed|already_exists)"));
    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_TABLET_PRE_SPLIT_SAMPLER_FAILED =
            new MetricWithLabelGroup<>("reason",
                    () -> new LongCounterMetric("tablet_pre_split_sampler_failed",
                            MetricUnit.REQUESTS, "total sampler failures by reason"));
    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_TABLET_PRE_SPLIT_TIER_USED =
            new MetricWithLabelGroup<>("tier",
                    () -> new LongCounterMetric("tablet_pre_split_tier_used",
                            MetricUnit.REQUESTS, "total Sample-Based Tablet Pre-Split invocations by tier"));
    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_TABLET_PRE_SPLIT_ELIGIBILITY_SKIPPED =
            new MetricWithLabelGroup<>("reason",
                    () -> new LongCounterMetric("tablet_pre_split_eligibility_skipped",
                            MetricUnit.REQUESTS, "total eligibility-gate skips by reason"));
    public static final MetricWithLabelGroup<LongCounterMetric> COUNTER_TABLET_PRE_SPLIT_DATA_TIER_FILE_SELECTION =
            new MetricWithLabelGroup<>("mode",
                    () -> new LongCounterMetric("tablet_pre_split_data_tier_file_selection",
                            MetricUnit.REQUESTS,
                            "total data-tier FILES samples by how their scanned files were chosen"));
    public static Histogram HISTO_TABLET_PRE_SPLIT_PRE_SUBMIT_WAIT_MS;
    public static Histogram HISTO_TABLET_PRE_SPLIT_POST_SUBMIT_WAIT_MS;
    public static Histogram HISTO_TABLET_PRE_SPLIT_BOUNDARIES_PLANNED;
    public static Histogram HISTO_TABLET_PRE_SPLIT_DATA_TIER_SCANNED_BYTES_PERCENT;

    public static Histogram HISTO_QUERY_LATENCY;

    // Per-catalog-type query latency histograms
    private static final Map<String, HistogramMetric> HISTO_CATALOG_QUERY_LATENCY_MAP = new ConcurrentHashMap<>();

    public static HistogramMetric getOrCreateCatalogQueryLatencyHistogram(String catalogType) {
        return HISTO_CATALOG_QUERY_LATENCY_MAP.computeIfAbsent(catalogType, k -> {
            HistogramMetric histogram = new HistogramMetric("catalog_query_latency_ms");
            histogram.addLabel(new MetricLabel("catalog_type", catalogType));
            METRIC_REGISTER.register(
                    MetricRegistry.name("catalog_query", "latency", "ms", catalogType), histogram);
            return histogram;
        });
    }

    public static Histogram HISTO_EDIT_LOG_WRITE_LATENCY;
    public static Histogram HISTO_JOURNAL_WRITE_LATENCY;
    public static Histogram HISTO_JOURNAL_WRITE_BATCH;
    public static Histogram HISTO_JOURNAL_WRITE_BYTES;
    public static Histogram HISTO_SHORTCIRCUIT_RPC_LATENCY;
    public static Histogram HISTO_DEPLOY_PLAN_FRAGMENTS_LATENCY;
    public static Histogram HISTO_TABLET_RESHARD_JOB_DURATION;
    public static LeaderAwareGaugeMetricLong GAUGE_LAKE_COMPACTION_SCORE_AT_TRIGGER;

    // Compaction score (rounded to the nearest integer) of the most recent compaction trigger.
    // Updated by CompactionScheduler when a new job lands in runningCompactions; exposed
    // read-only via the gauge above.
    private static final AtomicLong LATEST_COMPACTION_SCORE_AT_TRIGGER = new AtomicLong(0);

    public static void recordCompactionScoreAtTrigger(long score) {
        LATEST_COMPACTION_SCORE_AT_TRIGGER.set(score);
    }

    // following metrics will be updated by metric calculator
    public static GaugeMetricImpl<Double> GAUGE_QUERY_PER_SECOND;
    public static GaugeMetricImpl<Double> GAUGE_REQUEST_PER_SECOND;
    public static GaugeMetricImpl<Double> GAUGE_QUERY_ERR_RATE;
    public static GaugeMetricImpl<Double> GAUGE_QUERY_INTERNAL_ERR_RATE;
    public static GaugeMetricImpl<Double> GAUGE_QUERY_ANALYSIS_ERR_RATE;
    public static GaugeMetricImpl<Double> GAUGE_QUERY_TIMEOUT_RATE;

    // Per-catalog-type rate gauges
    public static final MetricWithLabelGroup<GaugeMetricImpl<Double>> GAUGE_CATALOG_QUERY_ERR_RATE =
            new MetricWithLabelGroup<>("catalog_type",
                    () -> new GaugeMetricImpl<>("catalog_query_err_rate", MetricUnit.NOUNIT,
                            "query error rate by catalog type"));

    public static final MetricWithLabelGroup<GaugeMetricImpl<Double>> GAUGE_CATALOG_QUERY_TIMEOUT_RATE =
            new MetricWithLabelGroup<>("catalog_type",
                    () -> new GaugeMetricImpl<>("catalog_query_timeout_rate", MetricUnit.NOUNIT,
                            "query timeout rate by catalog type"));

    public static final MetricWithLabelGroup<GaugeMetricImpl<Double>> GAUGE_CATALOG_QUERY_ANALYSIS_ERR_RATE =
            new MetricWithLabelGroup<>("catalog_type",
                    () -> new GaugeMetricImpl<>("catalog_query_analysis_err_rate", MetricUnit.NOUNIT,
                            "query analysis error rate by catalog type"));

    public static final MetricWithLabelGroup<GaugeMetricImpl<Double>> GAUGE_CATALOG_QUERY_INTERNAL_ERR_RATE =
            new MetricWithLabelGroup<>("catalog_type",
                    () -> new GaugeMetricImpl<>("catalog_query_internal_err_rate", MetricUnit.NOUNIT,
                            "query internal error rate by catalog type"));

    // these query latency is different from HISTO_QUERY_LATENCY, for these only summarize the latest queries, but HISTO_QUERY_LATENCY summarizes all queries.
    public static GaugeMetricImpl<Double> GAUGE_QUERY_LATENCY_MEAN;
    public static GaugeMetricImpl<Double> GAUGE_QUERY_LATENCY_MEDIAN;
    public static GaugeMetricImpl<Double> GAUGE_QUERY_LATENCY_P75;
    public static GaugeMetricImpl<Double> GAUGE_QUERY_LATENCY_P90;
    public static GaugeMetricImpl<Double> GAUGE_QUERY_LATENCY_P95;
    public static GaugeMetricImpl<Double> GAUGE_QUERY_LATENCY_P99;
    public static GaugeMetricImpl<Double> GAUGE_QUERY_LATENCY_P999;
    public static LeaderAwareGaugeMetricLong GAUGE_SPM_BASELINE_COUNT;
    public static LeaderAwareGaugeMetricLong GAUGE_MAX_JOURNAL_REPLAY_LAG;
    public static LeaderAwareGaugeMetricLong GAUGE_GTID_TIMESTAMP_AHEAD_OF_CLOCK_MS;
    public static LeaderAwareGaugeMetric<Long> GAUGE_MAX_TABLET_COMPACTION_SCORE;
    public static GaugeMetricImpl<Long> GAUGE_STACKED_JOURNAL_NUM;

    public static GaugeMetricImpl<Long> GAUGE_ENCRYPTION_KEY_NUM;

    public static GaugeMetric<Long> GAUGE_LOW_CARDINALITY_DICT_CACHE_BYTES;

    public static List<LeaderAwareGaugeMetric<Long>> GAUGE_ROUTINE_LOAD_LAGS;

    public static List<GaugeMetricImpl<Long>> GAUGE_MEMORY_USAGE_STATS;
    public static List<GaugeMetricImpl<Long>> GAUGE_OBJECT_COUNT_STATS;

    public static Histogram HISTO_CACHE_MISS_RATIO;
    public static GaugeMetricImpl<Float> GAUGE_CACHE_MISS_RATIO_AVERAGE;
    public static GaugeMetricImpl<Float> GAUGE_CACHE_MISS_RATIO_P50;
    public static GaugeMetricImpl<Float> GAUGE_CACHE_MISS_RATIO_P90;
    public static GaugeMetricImpl<Float> GAUGE_CACHE_MISS_RATIO_P99;

    // Currently, we use gauge for safe mode metrics, since we do not have unTyped metrics till now
    public static GaugeMetricImpl<Integer> GAUGE_SAFE_MODE;
    public static GaugeMetric<Long> GAUGE_THRIFT_SERVER_ACCEPTOR_STALL_MS;
    public static LongCounterMetric COUNTER_THRIFT_SERVER_REJECTED_CONNECTIONS;
    public static LongCounterMetric COUNTER_THRIFT_SERVER_EXPIRED_CONNECTIONS;
    public static Histogram HISTO_THRIFT_SERVER_QUEUE_WAIT_MS;
    public static LongCounterMetric COUNTER_THRIFT_CLIENT_RETRIES;

    private static final ScheduledThreadPoolExecutor METRIC_TIMER =
            ThreadPoolManager.newDaemonScheduledThreadPool(1, "Metric-Timer-Pool", true);
    private static final MetricCalculator METRIC_CALCULATOR = new MetricCalculator();

    /**
     * A creator for SlideWindowHistogram, which uses SlidingTimeWindowArrayReservoir as reservoir.
     */
    private static class SlideWindowHistogramCreator implements MetricRegistry.MetricSupplier<Histogram> {
        private static final SlideWindowHistogramCreator INSTANCE = new SlideWindowHistogramCreator();

        @Override
        public Histogram newMetric() {
            return new Histogram(new SlidingTimeWindowArrayReservoir(1, TimeUnit.MINUTES));
        }
    }

    public static synchronized void init() {
        if (hasInit) {
            return;
        }

        GAUGE_ROUTINE_LOAD_LAGS = new ArrayList<>();
        GAUGE_MEMORY_USAGE_STATS = new ArrayList<>();
        GAUGE_OBJECT_COUNT_STATS = new ArrayList<>();

        GAUGE_THRIFT_SERVER_ACCEPTOR_STALL_MS = new GaugeMetric<>(
                "thrift_server_acceptor_stall_ms", MetricUnit.MILLISECONDS,
                "milliseconds since the thrift accept loop last made progress") {
            @Override
            public Long getValue() {
                return ThriftServer.getAcceptorStallTimeMs();
            }
        };
        STARROCKS_METRIC_REGISTER.addMetric(GAUGE_THRIFT_SERVER_ACCEPTOR_STALL_MS);

        COUNTER_THRIFT_SERVER_REJECTED_CONNECTIONS = new LongCounterMetric(
                "thrift_server_rejected_connections_total", MetricUnit.REQUESTS,
                "total connections the thrift server closed because its worker pool was saturated");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_THRIFT_SERVER_REJECTED_CONNECTIONS);

        COUNTER_THRIFT_SERVER_EXPIRED_CONNECTIONS = new LongCounterMetric(
                "thrift_server_expired_connections_total", MetricUnit.REQUESTS,
                "total connections the thrift server closed unserved because they waited in the pending "
                        + "queue longer than thrift_server_queue_timeout_ms");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_THRIFT_SERVER_EXPIRED_CONNECTIONS);

        COUNTER_THRIFT_CLIENT_RETRIES = new LongCounterMetric(
                "thrift_client_retries_total", MetricUnit.REQUESTS,
                "total requests FE thrift rpc calls resent on a reopened connection after the previous one broke");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_THRIFT_CLIENT_RETRIES);

        // 1. gauge
        // build info
        GaugeMetricImpl<Long> buildInfo = new GaugeMetricImpl<>("build_info",
                MetricUnit.NOUNIT, "StarRocks FE build information", 1L);
        buildInfo.addLabel(new MetricLabel("version", Version.STARROCKS_VERSION))
                .addLabel(new MetricLabel("commit_hash", Version.STARROCKS_COMMIT_HASH));
        STARROCKS_METRIC_REGISTER.addMetric(buildInfo);

        // load jobs
        LoadMgr loadManger = GlobalStateMgr.getCurrentState().getLoadMgr();
        for (EtlJobType jobType : EtlJobType.values()) {
            // Only broker/spark/insert loads are stored into LoadManager,
            // so these 3 types of jobs are displayed, others are always 0.
            if (!(jobType == EtlJobType.BROKER || jobType == EtlJobType.SPARK || jobType == EtlJobType.INSERT)) {
                continue;
            }

            for (JobState state : JobState.values()) {
                Metric<Long> gauge = new LeaderAwareGaugeMetricLong("job",
                        MetricUnit.NOUNIT, "job statistics") {
                    @Override
                    public Long getValueLeader() {
                        return loadManger.getLoadJobNum(state, jobType);
                    }
                };
                gauge.addLabel(new MetricLabel("job", "load"))
                        .addLabel(new MetricLabel("type", jobType.name()))
                        .addLabel(new MetricLabel("state", state.name()));
                STARROCKS_METRIC_REGISTER.addMetric(gauge);
            }
        }

        // running alter job
        AlterJobMgr alter = GlobalStateMgr.getCurrentState().getAlterJobMgr();
        for (AlterJobV2.JobType jobType : AlterJobV2.JobType.values()) {
            if (jobType != AlterJobV2.JobType.SCHEMA_CHANGE && jobType != AlterJobV2.JobType.ROLLUP) {
                continue;
            }

            Metric<Long> gauge = new LeaderAwareGaugeMetricLong("job",
                    MetricUnit.NOUNIT, "job statistics") {
                @Override
                public Long getValueLeader() {
                    if (jobType == AlterJobV2.JobType.SCHEMA_CHANGE) {
                        return alter.getSchemaChangeHandler()
                                .getAlterJobV2Num(AlterJobV2.JobState.RUNNING);
                    } else {
                        return alter.getMaterializedViewHandler()
                                .getAlterJobV2Num(AlterJobV2.JobState.RUNNING);
                    }
                }
            };
            gauge.addLabel(new MetricLabel("job", "alter"))
                    .addLabel(new MetricLabel("type", jobType.name()))
                    .addLabel(new MetricLabel("state", "running"));
            STARROCKS_METRIC_REGISTER.addMetric(gauge);
        }

        // tablet reshard jobs
        TabletReshardJobMgr tabletReshardJobMgr = GlobalStateMgr.getCurrentState().getTabletReshardJobMgr();
        if (tabletReshardJobMgr != null) {
            for (TabletReshardJob.JobType reshardJobType : TabletReshardJob.JobType.values()) {
                for (TabletReshardJob.JobState reshardJobState : TabletReshardJob.JobState.values()) {
                    Metric<Long> gauge = new LeaderAwareGaugeMetricLong("job",
                            MetricUnit.NOUNIT, "job statistics") {
                        @Override
                        public Long getValueLeader() {
                            long count = 0;
                            for (TabletReshardJob job : tabletReshardJobMgr.getTabletReshardJobs().values()) {
                                if (job.getJobType() == reshardJobType && job.getJobState() == reshardJobState) {
                                    count++;
                                }
                            }
                            return count;
                        }
                    };
                    gauge.addLabel(new MetricLabel("job", "tablet_reshard"))
                            .addLabel(new MetricLabel("type", reshardJobType.name()))
                            .addLabel(new MetricLabel("state", reshardJobState.name()));
                    STARROCKS_METRIC_REGISTER.addMetric(gauge);
                }
            }

            Metric<Long> parallelTabletsGauge = new LeaderAwareGaugeMetricLong("tablet_reshard_parallel_tablets",
                    MetricUnit.NOUNIT, "number of tablets being resharded") {
                @Override
                public Long getValueLeader() {
                    return tabletReshardJobMgr.getTotalParallelTablets();
                }
            };
            STARROCKS_METRIC_REGISTER.addMetric(parallelTabletsGauge);
        }

        // capacity
        generateBackendsTabletMetrics();

        // journal id
        GaugeMetric<Long> maxJournalId = (GaugeMetric<Long>) new GaugeMetric<Long>(
                "max_journal_id", MetricUnit.NOUNIT, "max journal id of this frontends") {
            @Override
            public Long getValue() {
                return GlobalStateMgr.getCurrentState().getMaxJournalId();
            }
        };
        STARROCKS_METRIC_REGISTER.addMetric(maxJournalId);

        // metadata freshness of this node. Reported by every node, and unlike max_journal_replay_lag
        // below it is visible on the lagging node itself; it keeps growing while a single journal entry
        // is stuck in the applier, which is precisely when the node is serving frozen metadata.
        GaugeMetric<Long> metaReplayLagSecond = (GaugeMetric<Long>) new GaugeMetric<Long>(
                "meta_replay_lag_second", MetricUnit.SECONDS,
                "seconds by which the metadata replayed by this frontend lags behind the leader's clock") {
            @Override
            public Long getValue() {
                return GlobalStateMgr.getCurrentState().getMetaReplayLagSecond();
            }
        };
        STARROCKS_METRIC_REGISTER.addMetric(metaReplayLagSecond);

        // journal replay lag of the slowest follower/observer.
        // Leader-only: it is the only node that knows both the write frontier and, via heartbeat,
        // every other node's replayed journal id.
        GAUGE_MAX_JOURNAL_REPLAY_LAG = new LeaderAwareGaugeMetricLong(
                "max_journal_replay_lag", MetricUnit.NOUNIT,
                "max number of journals any alive follower/observer is behind the leader") {
            @Override
            public Long getValueLeader() {
                return getMaxJournalReplayLag();
            }
        };
        STARROCKS_METRIC_REGISTER.addMetric(GAUGE_MAX_JOURNAL_REPLAY_LAG);

        GAUGE_GTID_TIMESTAMP_AHEAD_OF_CLOCK_MS = new LeaderAwareGaugeMetricLong(
                "gtid_timestamp_ahead_of_clock_ms", MetricUnit.MILLISECONDS,
                "gtid generator lastTimestamp minus the local wall clock, floored at 0; " +
                "positive means the generator is ahead") {
            @Override
            public Long getValueLeader() {
                return GlobalStateMgr.getCurrentState().getGtidGenerator().getTimestampAheadOfClockMs();
            }
        };
        STARROCKS_METRIC_REGISTER.addMetric(GAUGE_GTID_TIMESTAMP_AHEAD_OF_CLOCK_MS);

        GAUGE_SPM_BASELINE_COUNT = new LeaderAwareGaugeMetricLong(
                SPM_BASELINE_COUNT_METRIC_NAME,
                MetricUnit.NOUNIT,
                "current number of global SPM baselines") {
            @Override
            public Long getValueLeader() {
                return GlobalStateMgr.getCurrentState().getSqlPlanStorage().getBaselineCount();
            }
        };
        STARROCKS_METRIC_REGISTER.addMetric(GAUGE_SPM_BASELINE_COUNT);

        // meta log total count
        GaugeMetric<Long> metaLogCount = new GaugeMetric<Long>(
                "meta_log_count", MetricUnit.NOUNIT, "meta log total count") {
            @Override
            public Long getValue() {
                return GlobalStateMgr.getCurrentState().getMaxJournalId() -
                        GlobalStateMgr.getCurrentState().getImageJournalId();
            }
        };
        STARROCKS_METRIC_REGISTER.addMetric(metaLogCount);

        GaugeMetric<Long> snapshotLastSuccessTime = new GaugeMetric<Long>(
                "cluster_snapshot_last_finished_time", MetricUnit.NOUNIT,
                "epoch millis of the last finished automated cluster snapshot, 0 if none") {
            @Override
            public Long getValue() {
                return GlobalStateMgr.getCurrentState().getClusterSnapshotMgr().getLastSuccessTimeMs();
            }
        };
        STARROCKS_METRIC_REGISTER.addMetric(snapshotLastSuccessTime);

        GaugeMetric<Long> snapshotConsecutiveFailures = new GaugeMetric<Long>(
                "cluster_snapshot_consecutive_failures", MetricUnit.NOUNIT,
                "consecutive failed automated cluster snapshot jobs since the last success") {
            @Override
            public Long getValue() {
                return (long) GlobalStateMgr.getCurrentState().getClusterSnapshotMgr().getConsecutiveFailureCount();
            }
        };
        STARROCKS_METRIC_REGISTER.addMetric(snapshotConsecutiveFailures);

        GaugeMetric<Long> recycleBinPartitionNum = new GaugeMetric<Long>(
                "recycle_bin_partition_num", MetricUnit.NOUNIT, "number of partitions in the catalog recycle bin") {
            @Override
            public Long getValue() {
                return (long) GlobalStateMgr.getCurrentState().getRecycleBin().getRecyclePartitionNum();
            }
        };
        STARROCKS_METRIC_REGISTER.addMetric(recycleBinPartitionNum);

        GaugeMetric<Long> recycleBinTableNum = new GaugeMetric<Long>(
                "recycle_bin_table_num", MetricUnit.NOUNIT, "number of tables in the catalog recycle bin") {
            @Override
            public Long getValue() {
                return (long) GlobalStateMgr.getCurrentState().getRecycleBin().getRecycleTableNum();
            }
        };
        STARROCKS_METRIC_REGISTER.addMetric(recycleBinTableNum);

        GaugeMetric<Long> recycleBinDatabaseNum = new GaugeMetric<Long>(
                "recycle_bin_database_num", MetricUnit.NOUNIT, "number of databases in the catalog recycle bin") {
            @Override
            public Long getValue() {
                return (long) GlobalStateMgr.getCurrentState().getRecycleBin().getRecycleDatabaseNum();
            }
        };
        STARROCKS_METRIC_REGISTER.addMetric(recycleBinDatabaseNum);

        // Finished transactions kept in memory. Most of them are inside the retention window on purpose
        // (label_keep_max_second, label_keep_max_num), so the value is not zero on a healthy FE: what shows a
        // cleanup that has stopped or cannot keep up is the value growing past what the retention allows.
        // Read without any transaction lock, so collecting metrics never waits for a cleanup round.
        GaugeMetric<Long> txnHistoricalObjectNum = new GaugeMetric<Long>(
                "historical_object_num", MetricUnit.NOUNIT,
                "number of historical objects kept in memory, bounded by the retention policy of the module") {
            @Override
            public Long getValue() {
                return GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getFinalStatusTxnNum();
            }
        };
        txnHistoricalObjectNum.addLabel(new MetricLabel("module", "txn"));
        STARROCKS_METRIC_REGISTER.addMetric(txnHistoricalObjectNum);

        // routine load jobs
        for (RoutineLoadJob.JobState state : RoutineLoadJob.JobState.values()) {
            Metric<Long> gauge = new LeaderAwareGaugeMetricLong("routine_load_jobs",
                    MetricUnit.NOUNIT, "routine load jobs") {
                @Override
                public Long getValueLeader() {
                    RoutineLoadMgr routineLoadManger = GlobalStateMgr.getCurrentState().getRoutineLoadMgr();
                    if (null == routineLoadManger) {
                        return 0L;
                    } else {
                        return (long) routineLoadManger.getRoutineLoadJobByState(Sets.newHashSet(state)).size();
                    }
                }
            };
            gauge.addLabel(new MetricLabel("state", state.name()));
            STARROCKS_METRIC_REGISTER.addMetric(gauge);
        }

        Metric<Long> routineLoadUnstableJobsGauge = new LeaderAwareGaugeMetricLong("routine_load_jobs",
                MetricUnit.NOUNIT, "routine load jobs") {
            @Override
            public Long getValueLeader() {
                RoutineLoadMgr routineLoadManger = GlobalStateMgr.getCurrentState().getRoutineLoadMgr();
                if (null == routineLoadManger) {
                    return 0L;
                }
                return routineLoadManger.numUnstableJobs();
            }
        };
        routineLoadUnstableJobsGauge.addLabel(new MetricLabel("state", "UNSTABLE"));
        STARROCKS_METRIC_REGISTER.addMetric(routineLoadUnstableJobsGauge);

        // qps, rps, error rate and query latency
        // these metrics should be set an init value, in case that metric calculator is not running
        GAUGE_QUERY_PER_SECOND = new GaugeMetricImpl<>("qps", MetricUnit.NOUNIT, "query per second");
        GAUGE_QUERY_PER_SECOND.setValue(0.0);
        STARROCKS_METRIC_REGISTER.addMetric(GAUGE_QUERY_PER_SECOND);

        GAUGE_REQUEST_PER_SECOND = new GaugeMetricImpl<>("rps", MetricUnit.NOUNIT, "request per second");
        GAUGE_REQUEST_PER_SECOND.setValue(0.0);
        STARROCKS_METRIC_REGISTER.addMetric(GAUGE_REQUEST_PER_SECOND);

        GAUGE_QUERY_ERR_RATE = new GaugeMetricImpl<>("query_err_rate", MetricUnit.NOUNIT, "query error rate");
        GAUGE_QUERY_ERR_RATE.setValue(0.0);
        STARROCKS_METRIC_REGISTER.addMetric(GAUGE_QUERY_ERR_RATE);

        GAUGE_QUERY_INTERNAL_ERR_RATE =
                new GaugeMetricImpl<>("query_internal_err_rate", MetricUnit.NOUNIT, "query internal error rate");
        GAUGE_QUERY_INTERNAL_ERR_RATE.setValue(0.0);
        STARROCKS_METRIC_REGISTER.addMetric(GAUGE_QUERY_INTERNAL_ERR_RATE);

        GAUGE_QUERY_ANALYSIS_ERR_RATE =
                new GaugeMetricImpl<>("query_analysis_err_rate", MetricUnit.NOUNIT, "query analysis error rate");
        GAUGE_QUERY_ANALYSIS_ERR_RATE.setValue(0.0);
        STARROCKS_METRIC_REGISTER.addMetric(GAUGE_QUERY_ANALYSIS_ERR_RATE);

        GAUGE_QUERY_TIMEOUT_RATE =
                new GaugeMetricImpl<>("query_timeout_rate", MetricUnit.NOUNIT, "query timeout rate");
        GAUGE_QUERY_TIMEOUT_RATE.setValue(0.0);
        STARROCKS_METRIC_REGISTER.addMetric(GAUGE_QUERY_TIMEOUT_RATE);

        // max tablet compaction score of all backends
        GAUGE_MAX_TABLET_COMPACTION_SCORE = new LeaderAwareGaugeMetricLong("max_tablet_compaction_score", MetricUnit.NOUNIT,
                "max tablet compaction score of all backends") {
            @Override
            public Long getValueLeader() {
                if (RunMode.isSharedDataMode()) {
                    return (long) GlobalStateMgr.getCurrentState().getCompactionMgr().getMaxCompactionScore();
                } else {
                    long maxCompactionScore = 0;
                    List<Metric> compactionScoreMetrics = MetricRepo.getMetricsByName(MetricRepo.TABLET_MAX_COMPACTION_SCORE);
                    for (Metric metric : compactionScoreMetrics) {
                        long compactionScore = ((LeaderAwareGaugeMetric<Long>) metric).getValue();
                        if (compactionScore > maxCompactionScore) {
                            maxCompactionScore = compactionScore;
                        }
                    }
                    return maxCompactionScore;
                }
            }
        };
        STARROCKS_METRIC_REGISTER.addMetric(GAUGE_MAX_TABLET_COMPACTION_SCORE);

        GAUGE_STACKED_JOURNAL_NUM = new GaugeMetricImpl<>(
                "editlog_stacked_num", MetricUnit.OPERATIONS, "counter of edit log that are stacked");
        GAUGE_STACKED_JOURNAL_NUM.setValue(0L);
        STARROCKS_METRIC_REGISTER.addMetric(GAUGE_STACKED_JOURNAL_NUM);

        GAUGE_ENCRYPTION_KEY_NUM = new GaugeMetricImpl<>(
                "encryption_key_num", MetricUnit.NOUNIT, "number of encryption keys in key manager");
        GAUGE_ENCRYPTION_KEY_NUM.setValue(0L);
        STARROCKS_METRIC_REGISTER.addMetric(GAUGE_ENCRYPTION_KEY_NUM);

        // Per-FE dict cache size, so not leader-aware.
        GAUGE_LOW_CARDINALITY_DICT_CACHE_BYTES = new GaugeMetric<Long>("low_cardinality_dict_cache_bytes", MetricUnit.BYTES,
                "total bytes of cached dictionary data in the low-cardinality global dictionary cache") {
            @Override
            public Long getValue() {
                IDictManager dictManager = IDictManager.getInstance();
                if (dictManager instanceof CacheDictManager) {
                    return ((CacheDictManager) dictManager).getCacheWeightedBytes();
                }
                return 0L;
            }
        };
        STARROCKS_METRIC_REGISTER.addMetric(GAUGE_LOW_CARDINALITY_DICT_CACHE_BYTES);

        // Per-FE: each FE initializes Ranger audit in its own process.
        STARROCKS_METRIC_REGISTER.addMetric(new GaugeMetric<Long>("ranger_audit_init_failed", MetricUnit.NOUNIT,
                "1 if this FE failed to initialize Ranger audit and writes no Ranger audit event, otherwise 0") {
            @Override
            public Long getValue() {
                return RangerAccessController.isAuditInitFailed() ? 1L : 0L;
            }
        });

        GAUGE_QUERY_LATENCY_MEAN =
                new GaugeMetricImpl<>("query_latency", MetricUnit.MILLISECONDS, "mean of query latency");
        GAUGE_QUERY_LATENCY_MEAN.addLabel(new MetricLabel("type", "mean"));
        GAUGE_QUERY_LATENCY_MEAN.setValue(0.0);
        STARROCKS_METRIC_REGISTER.addMetric(GAUGE_QUERY_LATENCY_MEAN);

        GAUGE_QUERY_LATENCY_MEDIAN =
                new GaugeMetricImpl<>("query_latency", MetricUnit.MILLISECONDS, "median of query latency");
        GAUGE_QUERY_LATENCY_MEDIAN.addLabel(new MetricLabel("type", "50_quantile"));
        GAUGE_QUERY_LATENCY_MEDIAN.setValue(0.0);
        STARROCKS_METRIC_REGISTER.addMetric(GAUGE_QUERY_LATENCY_MEDIAN);

        GAUGE_QUERY_LATENCY_P75 =
                new GaugeMetricImpl<>("query_latency", MetricUnit.MILLISECONDS, "p75 of query latency");
        GAUGE_QUERY_LATENCY_P75.addLabel(new MetricLabel("type", "75_quantile"));
        GAUGE_QUERY_LATENCY_P75.setValue(0.0);
        STARROCKS_METRIC_REGISTER.addMetric(GAUGE_QUERY_LATENCY_P75);

        GAUGE_QUERY_LATENCY_P90 =
                new GaugeMetricImpl<>("query_latency", MetricUnit.MILLISECONDS, "p90 of query latency");
        GAUGE_QUERY_LATENCY_P90.addLabel(new MetricLabel("type", "90_quantile"));
        GAUGE_QUERY_LATENCY_P90.setValue(0.0);
        STARROCKS_METRIC_REGISTER.addMetric(GAUGE_QUERY_LATENCY_P90);

        GAUGE_QUERY_LATENCY_P95 =
                new GaugeMetricImpl<>("query_latency", MetricUnit.MILLISECONDS, "p95 of query latency");
        GAUGE_QUERY_LATENCY_P95.addLabel(new MetricLabel("type", "95_quantile"));
        GAUGE_QUERY_LATENCY_P95.setValue(0.0);
        STARROCKS_METRIC_REGISTER.addMetric(GAUGE_QUERY_LATENCY_P95);

        GAUGE_QUERY_LATENCY_P99 =
                new GaugeMetricImpl<>("query_latency", MetricUnit.MILLISECONDS, "p99 of query latency");
        GAUGE_QUERY_LATENCY_P99.addLabel(new MetricLabel("type", "99_quantile"));
        GAUGE_QUERY_LATENCY_P99.setValue(0.0);
        STARROCKS_METRIC_REGISTER.addMetric(GAUGE_QUERY_LATENCY_P99);

        GAUGE_QUERY_LATENCY_P999 =
                new GaugeMetricImpl<>("query_latency", MetricUnit.MILLISECONDS, "p999 of query latency");
        GAUGE_QUERY_LATENCY_P999.addLabel(new MetricLabel("type", "999_quantile"));
        GAUGE_QUERY_LATENCY_P999.setValue(0.0);
        STARROCKS_METRIC_REGISTER.addMetric(GAUGE_QUERY_LATENCY_P999);

        HISTO_CACHE_MISS_RATIO = METRIC_REGISTER.histogram(MetricRegistry.name("query", "cache_miss_ratio", "permille"));

        GAUGE_CACHE_MISS_RATIO_AVERAGE =
                new GaugeMetricImpl<>("cache_miss_ratio", MetricUnit.NOUNIT, "average of cache miss ratio");
        GAUGE_CACHE_MISS_RATIO_AVERAGE.addLabel(new MetricLabel("type", "average"));
        GAUGE_CACHE_MISS_RATIO_AVERAGE.setValue(0.0f);
        STARROCKS_METRIC_REGISTER.addMetric(GAUGE_CACHE_MISS_RATIO_AVERAGE);

        GAUGE_CACHE_MISS_RATIO_P50 =
                new GaugeMetricImpl<>("cache_miss_ratio", MetricUnit.NOUNIT, "p50 of cache miss ratio");
        GAUGE_CACHE_MISS_RATIO_P50.addLabel(new MetricLabel("type", "50_quantile"));
        GAUGE_CACHE_MISS_RATIO_P50.setValue(0.0f);
        STARROCKS_METRIC_REGISTER.addMetric(GAUGE_CACHE_MISS_RATIO_P50);

        GAUGE_CACHE_MISS_RATIO_P90 =
                new GaugeMetricImpl<>("cache_miss_ratio", MetricUnit.NOUNIT, "p90 of cache miss ratio");
        GAUGE_CACHE_MISS_RATIO_P90.addLabel(new MetricLabel("type", "90_quantile"));
        GAUGE_CACHE_MISS_RATIO_P90.setValue(0.0f);
        STARROCKS_METRIC_REGISTER.addMetric(GAUGE_CACHE_MISS_RATIO_P90);

        GAUGE_CACHE_MISS_RATIO_P99 =
                new GaugeMetricImpl<>("cache_miss_ratio", MetricUnit.NOUNIT, "p99 of cache miss ratio");
        GAUGE_CACHE_MISS_RATIO_P99.addLabel(new MetricLabel("type", "99_quantile"));
        GAUGE_CACHE_MISS_RATIO_P99.setValue(0.0f);
        STARROCKS_METRIC_REGISTER.addMetric(GAUGE_CACHE_MISS_RATIO_P99);

        GAUGE_SAFE_MODE = new GaugeMetricImpl<>("safe_mode", MetricUnit.NOUNIT, "safe mode flag");
        GAUGE_SAFE_MODE.addLabel(new MetricLabel("type", "safe_mode"));
        GAUGE_SAFE_MODE.setValue(0);
        STARROCKS_METRIC_REGISTER.addMetric(GAUGE_SAFE_MODE);

        GaugeMetric<Long> gaugeReportQueueSize = new GaugeMetric<Long>(
                "report_queue_size", MetricUnit.NOUNIT, "report queue size") {
            @Override
            public Long getValue() {
                return (long) GlobalStateMgr.getCurrentState().getReportHandler().getReportQueueSize();
            }
        };
        STARROCKS_METRIC_REGISTER.addMetric(gaugeReportQueueSize);

        GaugeMetric<Long> totalTabletCount = new GaugeMetric<Long>(
                "tablet_count", MetricUnit.NOUNIT, "total tablet count") {
            @Override
            public Long getValue() {
                return GlobalStateMgr.getCurrentState().getTabletInvertedIndex().getTabletCount();
            }
        };
        STARROCKS_METRIC_REGISTER.addMetric(totalTabletCount);

        // 2. counter
        COUNTER_REQUEST_ALL = new LongCounterMetric("request_total", MetricUnit.REQUESTS, "total request");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_REQUEST_ALL);
        COUNTER_QUERY_ALL = new LongCounterMetric("query_total", MetricUnit.REQUESTS, "total query");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_QUERY_ALL);
        COUNTER_QUERY_ERR = new LongCounterMetric("query_err", MetricUnit.REQUESTS, "total error query");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_QUERY_ERR);
        COUNTER_QUERY_TIMEOUT = new LongCounterMetric("query_timeout", MetricUnit.REQUESTS, "total timeout query");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_QUERY_TIMEOUT);
        COUNTER_QUERY_SUCCESS = new LongCounterMetric("query_success", MetricUnit.REQUESTS, "total success query");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_QUERY_SUCCESS);
        COUNTER_SLOW_QUERY = new LongCounterMetric("slow_query", MetricUnit.REQUESTS, "total slow query");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_SLOW_QUERY);
        COUNTER_ICEBERG_TIME_TRAVEL_QUERY_TOTAL = new LongCounterMetric(ICEBERG_TIME_TRAVEL_QUERY_TOTAL_METRIC_NAME,
                MetricUnit.REQUESTS, ICEBERG_TIME_TRAVEL_QUERY_TOTAL_METRIC_DESC);
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_ICEBERG_TIME_TRAVEL_QUERY_TOTAL);
        COUNTER_PLAN_ADVISOR_OPTIMIZATION_DURATION_MS_TOTAL = new LongCounterMetric(
                PLAN_ADVISOR_OPTIMIZATION_DURATION_MS_TOTAL_METRIC_NAME,
                MetricUnit.MILLISECONDS,
                PLAN_ADVISOR_OPTIMIZATION_DURATION_MS_TOTAL_METRIC_DESC);
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_PLAN_ADVISOR_OPTIMIZATION_DURATION_MS_TOTAL);
        COUNTER_QUERY_QUEUE_PENDING = new LongCounterMetric("query_queue_pending", MetricUnit.REQUESTS,
                "total pending query");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_QUERY_QUEUE_PENDING);

        COUNTER_QUERY_QUEUE_SLOT_PENDING = new LongCounterMetric("query_queue_slot_pending", MetricUnit.REQUESTS,
                "total pending query slot");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_QUERY_QUEUE_SLOT_PENDING);
        COUNTER_QUERY_QUEUE_SLOT_RUNNING = new LongCounterMetric("query_queue_slot_running", MetricUnit.REQUESTS,
                "total running query slot");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_QUERY_QUEUE_SLOT_RUNNING);

        COUNTER_QUERY_QUEUE_TOTAL = new LongCounterMetric("query_queue_total", MetricUnit.REQUESTS,
                "total history queued query");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_QUERY_QUEUE_TOTAL);
        COUNTER_QUERY_QUEUE_TIMEOUT = new LongCounterMetric("query_queue_timeout", MetricUnit.REQUESTS,
                "total history query for timeout in queue");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_QUERY_QUEUE_TIMEOUT);
        COUNTER_LOAD_ADD = new LongCounterMetric("load_add", MetricUnit.REQUESTS, "total load submit");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_LOAD_ADD);
        COUNTER_ROUTINE_LOAD_PAUSED =
                new LongCounterMetric("routine_load_paused", MetricUnit.REQUESTS, "counter of routine load paused");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_ROUTINE_LOAD_PAUSED);
        COUNTER_LOAD_FINISHED = new LongCounterMetric("load_finished", MetricUnit.REQUESTS, "total load finished");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_LOAD_FINISHED);
        COUNTER_EDIT_LOG_WRITE =
                new LongCounterMetric("edit_log_write", MetricUnit.OPERATIONS, "counter of edit log write into bdbje");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_EDIT_LOG_WRITE);
        COUNTER_EDIT_LOG_READ =
                new LongCounterMetric("edit_log_read", MetricUnit.OPERATIONS, "counter of edit log read from bdbje");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_EDIT_LOG_READ);
        COUNTER_EDIT_LOG_SIZE_BYTES =
                new LongCounterMetric("edit_log_size_bytes", MetricUnit.BYTES, "size of edit log");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_EDIT_LOG_SIZE_BYTES);
        for (JournalType journalType : JournalType.values()) {
            registerEditLogRetainedMetrics(journalType);
        }
        COUNTER_IMAGE_WRITE = new LongCounterMetric("image_write", MetricUnit.OPERATIONS, "counter of image generated");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_IMAGE_WRITE);
        COUNTER_IMAGE_PUSH = new LongCounterMetric("image_push", MetricUnit.OPERATIONS,
                "counter of image succeeded in pushing to other frontends");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_IMAGE_PUSH);

        COUNTER_SHORTCIRCUIT_QUERY = new LongCounterMetric("shortcircuit_query", MetricUnit.REQUESTS, "total shortcircuit query");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_SHORTCIRCUIT_QUERY);
        COUNTER_SHORTCIRCUIT_RPC = new LongCounterMetric("shortcircuit_rpc", MetricUnit.REQUESTS, "total shortcircuit rpc");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_SHORTCIRCUIT_RPC);
        COUNTER_BACKEND_SERVICE_RPC = new LongCounterMetric("brpc_backend_service", MetricUnit.REQUESTS,
                "total backend service rpc");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_BACKEND_SERVICE_RPC);
        COUNTER_LAKE_SERVICE_RPC = new LongCounterMetric("brpc_lake_service", MetricUnit.REQUESTS, "total lake service rpc");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_LAKE_SERVICE_RPC);
        GaugeMetric<Long> brpcTotal = (GaugeMetric<Long>) new GaugeMetric<Long>("brpc_total", MetricUnit.REQUESTS, "total brpc") {
            @Override
            public Long getValue() {
                return COUNTER_BACKEND_SERVICE_RPC.getValue() + COUNTER_LAKE_SERVICE_RPC.getValue();
            }
        };
        STARROCKS_METRIC_REGISTER.addMetric(brpcTotal);
        COUNTER_BRPC_EXEC_PLAN_FRAGMENT = new LongCounterMetric(
                "brpc_exec_plan_fragment", MetricUnit.REQUESTS, "total brpc exec plan fragment");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_BRPC_EXEC_PLAN_FRAGMENT);
        COUNTER_BRPC_EXEC_PLAN_FRAGMENT_ERROR = new LongCounterMetric(
                "brpc_exec_plan_fragment_error", MetricUnit.REQUESTS, "total brpc exec plan fragment error");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_BRPC_EXEC_PLAN_FRAGMENT_ERROR);

        COUNTER_QUERY_ANALYSIS_ERR = new LongCounterMetric("query_analysis_err", MetricUnit.REQUESTS,
                                                           "total analysis error query");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_QUERY_ANALYSIS_ERR);

        COUNTER_QUERY_INTERNAL_ERR = new LongCounterMetric("query_internal_err", MetricUnit.REQUESTS,
                                                           "total internal error query");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_QUERY_INTERNAL_ERR);

        COUNTER_TXN_REJECT =
                new LeaderAwareCounterMetricLong("txn_reject", MetricUnit.REQUESTS, "counter of rejected transactions");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_TXN_REJECT);
        COUNTER_TXN_BEGIN =
                new LeaderAwareCounterMetricLong("txn_begin", MetricUnit.REQUESTS, "counter of beginning transactions");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_TXN_BEGIN);
        COUNTER_TXN_SUCCESS =
                new LeaderAwareCounterMetricLong("txn_success", MetricUnit.REQUESTS, "counter of success transactions");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_TXN_SUCCESS);
        COUNTER_TXN_FAILED =
                new LeaderAwareCounterMetricLong("txn_failed", MetricUnit.REQUESTS, "counter of failed transactions");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_TXN_FAILED);
        COUNTER_LAKE_COMPACTION_SUCCESS =
                new LeaderAwareCounterMetricLong("lake_compaction_success", MetricUnit.REQUESTS,
                        "counter of successful lake compaction jobs");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_LAKE_COMPACTION_SUCCESS);
        COUNTER_LAKE_COMPACTION_PARTIAL_SUCCESS =
                new LeaderAwareCounterMetricLong("lake_compaction_partial_success", MetricUnit.REQUESTS,
                        "counter of partially successful lake compaction jobs");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_LAKE_COMPACTION_PARTIAL_SUCCESS);
        COUNTER_LAKE_COMPACTION_FAILED =
                new LeaderAwareCounterMetricLong("lake_compaction_failed", MetricUnit.REQUESTS,
                        "counter of failed lake compaction jobs");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_LAKE_COMPACTION_FAILED);
        GAUGE_LAKE_COMPACTION_RUNNING = new LeaderAwareGaugeMetricLong("lake_compaction_running", MetricUnit.NOUNIT,
                "number of currently running lake compaction jobs") {
            @Override
            public Long getValueLeader() {
                return (long) GlobalStateMgr.getCurrentState().getCompactionMgr().getRunningCompactionCount();
            }
        };
        STARROCKS_METRIC_REGISTER.addMetric(GAUGE_LAKE_COMPACTION_RUNNING);
        // Distinct from lake_compaction_running (which counts jobs, one per partition): this
        // counts the running tablet-level compaction tasks summed across all running jobs — the
        // same unit bounded by Config.lake_compaction_max_tasks.
        GAUGE_LAKE_COMPACTION_RUNNING_TASKS = new LeaderAwareGaugeMetricLong(
                "lake_compaction_running_tasks", MetricUnit.NOUNIT,
                "number of running lake compaction tablet-level tasks across all running jobs") {
            @Override
            public Long getValueLeader() {
                return (long) GlobalStateMgr.getCurrentState().getCompactionMgr().getRunningCompactionTaskCount();
            }
        };
        STARROCKS_METRIC_REGISTER.addMetric(GAUGE_LAKE_COMPACTION_RUNNING_TASKS);
<<<<<<< HEAD
=======
        GAUGE_LAKE_COMPACTION_PARTITION_MAX_CONSECUTIVE_ABNORMAL_COUNT =
                new SettableLeaderAwareGaugeMetricLong(
                        "lake_compaction_partition_max_consecutive_abnormal_count",
                        MetricUnit.NOUNIT,
                        "Maximum number of consecutive abnormal compaction attempts "
                                + "for any physical partition on the current FE leader.");
        STARROCKS_METRIC_REGISTER.addMetric(
                GAUGE_LAKE_COMPACTION_PARTITION_MAX_CONSECUTIVE_ABNORMAL_COUNT);
        COUNTER_TXN_COUNT_EVICTION = new LeaderAwareCounterMetricLong(
                "txn_count_eviction", MetricUnit.REQUESTS,
                "counter of finished transactions evicted by count (label_keep_max_num) before label_keep_max_second");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_TXN_COUNT_EVICTION);
        COUNTER_TXN_TERMINAL_CACHE_HIT = new LeaderAwareCounterMetricLong(
                "txn_terminal_cache_hit", MetricUnit.REQUESTS,
                "counter of evicted-transaction re-commits/probes answered from the terminal-state cache");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_TXN_TERMINAL_CACHE_HIT);
        COUNTER_TXN_TERMINAL_CACHE_CAPACITY_EVICTION = new LeaderAwareCounterMetricLong(
                "txn_terminal_cache_capacity_eviction", MetricUnit.REQUESTS,
                "counter of terminal transaction outcomes dropped by the terminal-state cache cap before "
                        + "label_keep_max_second");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_TXN_TERMINAL_CACHE_CAPACITY_EVICTION);
        COUNTER_TXN_CLEANUP_FAILED = new LongCounterMetric("cleanup_failed_total", MetricUnit.OPERATIONS,
                "total number of failures while cleaning up historical objects");
        COUNTER_TXN_CLEANUP_FAILED.addLabel(new MetricLabel("module", "txn"));
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_TXN_CLEANUP_FAILED);
>>>>>>> fdd0953cc28... [Enhancement] Keep cleaning finished transactions when one of them fails (#72523)
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_PUBLISH_VERSION_DAEMON_LOOP);
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_LAKE_PUBLISH_BATCH_RETRY);
        COUNTER_ROUTINE_LOAD_ROWS =
                new LongCounterMetric("routine_load_rows", MetricUnit.ROWS, "total rows of routine load");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_ROUTINE_LOAD_ROWS);
        COUNTER_ROUTINE_LOAD_RECEIVED_BYTES = new LongCounterMetric("routine_load_receive_bytes", MetricUnit.BYTES,
                "total received bytes of routine load");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_ROUTINE_LOAD_RECEIVED_BYTES);
        COUNTER_ROUTINE_LOAD_ERROR_ROWS = new LongCounterMetric("routine_load_error_rows", MetricUnit.ROWS,
                "total error rows of routine load");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_ROUTINE_LOAD_ERROR_ROWS);
        // the rounds of routine load jobs by the way they ran; their rate is the cluster's round frequency
        COUNTER_ROUTINE_LOAD_COORDINATED_ROUNDS = new LongCounterMetric("routine_load_rounds", MetricUnit.REQUESTS,
                "total rounds of routine load jobs by the way they ran");
        COUNTER_ROUTINE_LOAD_COORDINATED_ROUNDS.addLabel(new MetricLabel("execution_path", "coordinated"));
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_ROUTINE_LOAD_COORDINATED_ROUNDS);
        COUNTER_ROUTINE_LOAD_CLASSIC_ROUNDS = new LongCounterMetric("routine_load_rounds", MetricUnit.REQUESTS,
                "total rounds of routine load jobs by the way they ran");
        COUNTER_ROUTINE_LOAD_CLASSIC_ROUNDS.addLabel(new MetricLabel("execution_path", "classic"));
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_ROUTINE_LOAD_CLASSIC_ROUNDS);
        COUNTER_ROUTINE_LOAD_ROUND_BACKOFFS = new LongCounterMetric("routine_load_round_backoffs",
                MetricUnit.REQUESTS, "total failed rounds of coordinated routine load jobs that retry after a backoff");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_ROUTINE_LOAD_ROUND_BACKOFFS);

        COUNTER_UNFINISHED_BACKUP_JOB = new LongCounterMetric("unfinished_backup_job", MetricUnit.REQUESTS,
                "current unfinished backup job");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_UNFINISHED_BACKUP_JOB);
        COUNTER_BACKUP_SNAPSHOT_CLEAN_SUCCESS = new LongCounterMetric("backup_snapshot_clean_success",
                MetricUnit.REQUESTS, "total backup snapshots deleted by ttl cleanup or DROP SNAPSHOT");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_BACKUP_SNAPSHOT_CLEAN_SUCCESS);
        COUNTER_BACKUP_SNAPSHOT_CLEAN_FAILED = new LongCounterMetric("backup_snapshot_clean_failed",
                MetricUnit.REQUESTS, "total failed attempts to delete a backup snapshot");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_BACKUP_SNAPSHOT_CLEAN_FAILED);
        COUNTER_UNFINISHED_RESTORE_JOB = new LongCounterMetric("unfinished_restore_job", MetricUnit.REQUESTS,
                "current unfinished restore job");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_UNFINISHED_RESTORE_JOB);

        COUNTER_SQL_BLOCK_HIT_COUNT = new LongCounterMetric("sql_block_hit_count", MetricUnit.REQUESTS,
                                                           "total sql block hit count");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_SQL_BLOCK_HIT_COUNT);

        List<Database> dbs = Lists.newArrayList();
        if (GlobalStateMgr.getCurrentState().getLocalMetastore().getIdToDb() != null) {
            for (Map.Entry<Long, Database> entry : GlobalStateMgr.getCurrentState().getLocalMetastore().getIdToDb().entrySet()) {
                dbs.add(entry.getValue());
            }

            for (Database db : dbs) {
                AbstractJob jobI = GlobalStateMgr.getCurrentState().getBackupHandler().getJob(db.getId());
                if (jobI instanceof BackupJob && !((BackupJob) jobI).isDone()) {
                    COUNTER_UNFINISHED_BACKUP_JOB.increase(1L);
                } else if (jobI instanceof RestoreJob && !((RestoreJob) jobI).isDone()) {
                    COUNTER_UNFINISHED_RESTORE_JOB.increase(1L);
                }

            }
        }

        COUNTER_VACUUM_FILES_NUMBER = new LongCounterMetric("vacuum_files_count", MetricUnit.REQUESTS,
                "total files have been vacuumed");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_VACUUM_FILES_NUMBER);
        COUNTER_VACUUM_FILES_BYTES = new LongCounterMetric("vacuum_files_bytes", MetricUnit.BYTES,
                "total file bytes have been vacuumed");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_VACUUM_FILES_BYTES);

        COUNTER_TABLET_RESHARD_SPLIT_JOB_TOTAL = new LongCounterMetric("tablet_reshard_job_total",
                MetricUnit.REQUESTS, "total tablet reshard split jobs created");
        COUNTER_TABLET_RESHARD_SPLIT_JOB_TOTAL.addLabel(new MetricLabel("type", "split"));
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_TABLET_RESHARD_SPLIT_JOB_TOTAL);
        COUNTER_TABLET_RESHARD_MERGE_JOB_TOTAL = new LongCounterMetric("tablet_reshard_job_total",
                MetricUnit.REQUESTS, "total tablet reshard merge jobs created");
        COUNTER_TABLET_RESHARD_MERGE_JOB_TOTAL.addLabel(new MetricLabel("type", "merge"));
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_TABLET_RESHARD_MERGE_JOB_TOTAL);

        COUNTER_TABLET_RESHARD_SPLIT_JOB_FINISHED = new LongCounterMetric("tablet_reshard_job_finished",
                MetricUnit.REQUESTS, "total tablet reshard split jobs finished");
        COUNTER_TABLET_RESHARD_SPLIT_JOB_FINISHED.addLabel(new MetricLabel("type", "split"));
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_TABLET_RESHARD_SPLIT_JOB_FINISHED);
        COUNTER_TABLET_RESHARD_MERGE_JOB_FINISHED = new LongCounterMetric("tablet_reshard_job_finished",
                MetricUnit.REQUESTS, "total tablet reshard merge jobs finished");
        COUNTER_TABLET_RESHARD_MERGE_JOB_FINISHED.addLabel(new MetricLabel("type", "merge"));
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_TABLET_RESHARD_MERGE_JOB_FINISHED);

        COUNTER_TABLET_RESHARD_SPLIT_JOB_ABORTED = new LongCounterMetric("tablet_reshard_job_aborted",
                MetricUnit.REQUESTS, "total tablet reshard split jobs aborted");
        COUNTER_TABLET_RESHARD_SPLIT_JOB_ABORTED.addLabel(new MetricLabel("type", "split"));
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_TABLET_RESHARD_SPLIT_JOB_ABORTED);
        COUNTER_TABLET_RESHARD_MERGE_JOB_ABORTED = new LongCounterMetric("tablet_reshard_job_aborted",
                MetricUnit.REQUESTS, "total tablet reshard merge jobs aborted");
        COUNTER_TABLET_RESHARD_MERGE_JOB_ABORTED.addLabel(new MetricLabel("type", "merge"));
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_TABLET_RESHARD_MERGE_JOB_ABORTED);

        COUNTER_TABLET_RESHARD_PUBLISH_FAILED = new LongCounterMetric("tablet_reshard_publish_failed",
                MetricUnit.REQUESTS, "total tablet reshard publish attempts that failed and will be retried");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_TABLET_RESHARD_PUBLISH_FAILED);

        COUNTER_TABLET_RESHARD_MERGE_CANDIDATE_BLOCKED = new LongCounterMetric(
                "tablet_reshard_merge_candidate_blocked", MetricUnit.NOUNIT,
                "cumulative count of tablet-exclusion events from merge planning (monitor the rate of "
                        + "increase, not the raw value); a tablet is excluded because it still holds "
                        + "merge-blocking shared data files, or has not yet been proven free of them");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_TABLET_RESHARD_MERGE_CANDIDATE_BLOCKED);

        COUNTER_TABLET_PRE_SPLIT_POST_SUBMIT_HARD_CAP = new LongCounterMetric(
                "tablet_pre_split_post_submit_hard_cap", MetricUnit.REQUESTS,
                "total Sample-Based Tablet Pre-Split post-submit hard-cap events (load transaction aborted)");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_TABLET_PRE_SPLIT_POST_SUBMIT_HARD_CAP);

        COUNTER_TABLET_PRE_SPLIT_LOAD_ABORT = new LongCounterMetric(
                "tablet_pre_split_load_abort", MetricUnit.REQUESTS,
                "total load transactions aborted because of Sample-Based Tablet Pre-Split");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_TABLET_PRE_SPLIT_LOAD_ABORT);

        COUNTER_TABLET_PRE_SPLIT_SAMPLER_INVOCATIONS = new LongCounterMetric(
                "tablet_pre_split_sampler_invocations", MetricUnit.REQUESTS,
                "total sampler invocations driven by Sample-Based Tablet Pre-Split");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_TABLET_PRE_SPLIT_SAMPLER_INVOCATIONS);

        COUNTER_TABLET_PRE_SPLIT_PARTITIONS_CAPPED = new LongCounterMetric(
                "tablet_pre_split_partitions_capped", MetricUnit.REQUESTS,
                "total predicted partitions dropped by the Sample-Based Tablet Pre-Split per-load cap "
                        + "(tablet_pre_split_max_partitions_per_load)");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_TABLET_PRE_SPLIT_PARTITIONS_CAPPED);

        COUNTER_TABLET_PRE_SPLIT_PARTITIONS_TOTAL = new LongCounterMetric(
                "tablet_pre_split_partitions_total", MetricUnit.REQUESTS,
                "total target partitions counted by the Sample-Based Tablet Pre-Split "
                        + "multi-partition coordinator (one increment per PartitionSamples entry)");
        STARROCKS_METRIC_REGISTER.addMetric(COUNTER_TABLET_PRE_SPLIT_PARTITIONS_TOTAL);

        // 3. histogram
        HISTO_QUERY_LATENCY = METRIC_REGISTER.histogram(MetricRegistry.name("query", "latency", "ms"));
        HISTO_EDIT_LOG_WRITE_LATENCY =
                METRIC_REGISTER.histogram(MetricRegistry.name("editlog", "write", "latency", "ms"));
        HISTO_JOURNAL_WRITE_LATENCY =
                METRIC_REGISTER.histogram(MetricRegistry.name("journal", "write", "latency", "ms"));
        HISTO_JOURNAL_WRITE_BATCH =
                METRIC_REGISTER.histogram(MetricRegistry.name("journal", "write", "batch"));
        HISTO_JOURNAL_WRITE_BYTES =
                METRIC_REGISTER.histogram(MetricRegistry.name("journal", "write", "bytes"));
        HISTO_SHORTCIRCUIT_RPC_LATENCY = METRIC_REGISTER.histogram(MetricRegistry.name("shortcircuit", "latency", "ms"));
        // How long connections sat in the thrift server pending queue before a worker reached them,
        // sampled whether the connection was then served or dropped as expired. This is the leading
        // indicator of thrift saturation: it rises while the pool is still keeping up, well before
        // rejections start.
        HISTO_THRIFT_SERVER_QUEUE_WAIT_MS = METRIC_REGISTER.histogram(
                MetricRegistry.name("thrift_server", "queue_wait", "ms"));
        HISTO_DEPLOY_PLAN_FRAGMENTS_LATENCY = METRIC_REGISTER.histogram(
                MetricRegistry.name("deploy_plan_fragments", "latency", "ms"));
        HISTO_TABLET_RESHARD_JOB_DURATION = METRIC_REGISTER.histogram(
                MetricRegistry.name("tablet_reshard_job", "duration", "ms"));
        HISTO_TABLET_PRE_SPLIT_PRE_SUBMIT_WAIT_MS = METRIC_REGISTER.histogram(
                MetricRegistry.name("tablet_pre_split", "pre_submit_wait", "ms"));
        HISTO_TABLET_PRE_SPLIT_POST_SUBMIT_WAIT_MS = METRIC_REGISTER.histogram(
                MetricRegistry.name("tablet_pre_split", "post_submit_wait", "ms"));
        HISTO_TABLET_PRE_SPLIT_BOUNDARIES_PLANNED = METRIC_REGISTER.histogram(
                MetricRegistry.name("tablet_pre_split", "boundaries_planned"));
        HISTO_TABLET_PRE_SPLIT_DATA_TIER_SCANNED_BYTES_PERCENT = METRIC_REGISTER.histogram(
                MetricRegistry.name("tablet_pre_split", "data_tier_scanned_bytes", "percent"));
        // Compaction score (rounded to the nearest integer) of the most recent partition that
        // triggered a lake compaction. The trigger picks partitions by *max* tablet score, so we
        // expose the max (not the average) — keeps the metric aligned with the scheduler's
        // selection criterion. Sub-integer precision is not needed for this metric.
        GAUGE_LAKE_COMPACTION_SCORE_AT_TRIGGER = new LeaderAwareGaugeMetricLong(
                "lake_compaction_score_at_trigger", MetricUnit.NOUNIT,
                "compaction score of the most recent compaction trigger; max score across the partition's tablets") {
            @Override
            public Long getValueLeader() {
                return LATEST_COMPACTION_SCORE_AT_TRIGGER.get();
            }
        };
        STARROCKS_METRIC_REGISTER.addMetric(GAUGE_LAKE_COMPACTION_SCORE_AT_TRIGGER);

        STARROCKS_METRIC_REGISTER.addMetric(SYNC_STATS_LOAD_BUDGET_EXHAUSTED_TOTAL);

        // init system metrics
        initSystemMetrics();

        // init process memory metrics
        initProcessMemoryMetrics();

        // init clone metrics
        initCloneMetrics();

        // init statistics cache metrics
        if (Config.enable_statistic_cache_metrics) {
            initStatisticsCacheMetrics();
        }

        updateMetrics();
        hasInit = true;

        if (Config.enable_metric_calculator) {
            METRIC_TIMER.scheduleAtFixedRate(METRIC_CALCULATOR, 0, 15 * 1000L, TimeUnit.MILLISECONDS);
        }
    }

    /**
     * Max number of journals that any alive follower/observer still has to replay to catch up
     * with the leader.
     *
     * The leader's own journal id is the write frontier; every other node's replayed journal id
     * arrives with its heartbeat (see Frontend#handleHbResponse). Dead nodes are skipped, because
     * their reported id is frozen at the last successful heartbeat: counting them would pin this
     * gauge at an ever growing value that says nothing about replay speed, and liveness is already
     * reported separately through SHOW FRONTENDS.
     *
     * Returns 0 when no other node is alive, and never returns a negative value.
     */
    @VisibleForTesting
    static long getMaxJournalReplayLag() {
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        long leaderJournalId = globalStateMgr.getMaxJournalId();
        long maxLag = 0;
        for (Frontend fe : globalStateMgr.getNodeMgr().getOtherFrontends()) {
            if (!fe.isAlive()) {
                continue;
            }
            maxLag = Math.max(maxLag, leaderJournalId - fe.getReplayedJournalId());
        }
        return maxLag;
    }

    private static void initStatisticsCacheMetrics() {
        final var storage = GlobalStateMgr.getCurrentState().getStatisticStorage();
        if (storage instanceof CachedStatisticStorage cachedStatisticStorage) {
            for (var nameCachePair : cachedStatisticStorage.getNamedCacheMap().entrySet()) {
                final var cacheName = nameCachePair.getKey();
                final var cache = nameCachePair.getValue();
                addStatisticsCacheCounter(cacheName, cache, "statistics_cache_hit_count",
                        "Cumulative number of statistics cache hits", c -> c.stats().hitCount());
                addStatisticsCacheCounter(cacheName, cache, "statistics_cache_miss_count",
                        "Cumulative number of statistics cache misses", c -> c.stats().missCount());
                addStatisticsCacheCounter(cacheName, cache, "statistics_cache_eviction_count",
                        "Cumulative number of statistics cache evictions", c -> c.stats().evictionCount());
                addStatisticsCacheCounter(cacheName, cache, "statistics_cache_load_success_count",
                        "Cumulative number of successful statistics cache loads",
                        c -> c.stats().loadSuccessCount());
                addStatisticsCacheCounter(cacheName, cache, "statistics_cache_load_failure_count",
                        "Cumulative number of failed statistics cache loads",
                        c -> c.stats().loadFailureCount());
                // Current cache occupancy — a point-in-time value, so it stays a GAUGE.
                addStatisticsCacheGauge(cacheName, cache, "statistics_cache_entries",
                        "Number of entries currently held in the statistics cache",
                        LoadingCache::estimatedSize);
            }
        }

    }

    private static void addStatisticsCacheGauge(String cacheName, LoadingCache<?, ?> cache, String metricName, String description,
                                                Function<LoadingCache<?, ?>, Long> cacheMetricFun) {
        final var gauge = new GaugeMetric<>(metricName, MetricUnit.NOUNIT, description) {
            @Override
            public Long getValue() {
                return cache == null ? 0L : cacheMetricFun.apply(cache);
            }
        };
        gauge.addLabel(new MetricLabel("cache", cacheName));
        STARROCKS_METRIC_REGISTER.addMetric(gauge);
    }

    private static void addStatisticsCacheCounter(String cacheName, LoadingCache<?, ?> cache, String metricName,
                                                  String description, Function<LoadingCache<?, ?>, Long> cacheMetricFun) {
        final var counter = new CounterMetric<Long>(metricName, MetricUnit.NOUNIT, description) {
            @Override
            public void increase(Long delta) {
                // No-op: the value is pulled on demand from Caffeine's cumulative stats
            }

            @Override
            public Long getValue() {
                return cache == null ? 0L : cacheMetricFun.apply(cache);
            }
        };
        counter.addLabel(new MetricLabel("cache", cacheName));
        STARROCKS_METRIC_REGISTER.addMetric(counter);
    }

    private static void initSystemMetrics() {
        // TCP retransSegs
        GaugeMetric<Long> tcpRetransSegs = (GaugeMetric<Long>) new GaugeMetric<Long>(
                "snmp", MetricUnit.NOUNIT, "All TCP packets retransmitted") {
            @Override
            public Long getValue() {
                return SYSTEM_METRICS.tcpRetransSegs;
            }
        };
        tcpRetransSegs.addLabel(new MetricLabel("name", "tcp_retrans_segs"));
        STARROCKS_METRIC_REGISTER.addMetric(tcpRetransSegs);

        // TCP inErrs
        GaugeMetric<Long> tpcInErrs = (GaugeMetric<Long>) new GaugeMetric<Long>(
                "snmp", MetricUnit.NOUNIT, "The number of all problematic TCP packets received") {
            @Override
            public Long getValue() {
                return SYSTEM_METRICS.tcpInErrs;
            }
        };
        tpcInErrs.addLabel(new MetricLabel("name", "tcp_in_errs"));
        STARROCKS_METRIC_REGISTER.addMetric(tpcInErrs);

        // TCP inSegs
        GaugeMetric<Long> tpcInSegs = (GaugeMetric<Long>) new GaugeMetric<Long>(
                "snmp", MetricUnit.NOUNIT, "The number of all TCP packets received") {
            @Override
            public Long getValue() {
                return SYSTEM_METRICS.tcpInSegs;
            }
        };
        tpcInSegs.addLabel(new MetricLabel("name", "tcp_in_segs"));
        STARROCKS_METRIC_REGISTER.addMetric(tpcInSegs);

        // TCP outSegs
        GaugeMetric<Long> tpcOutSegs = (GaugeMetric<Long>) new GaugeMetric<Long>(
                "snmp", MetricUnit.NOUNIT, "The number of all TCP packets send with RST") {
            @Override
            public Long getValue() {
                return SYSTEM_METRICS.tcpOutSegs;
            }
        };
        tpcOutSegs.addLabel(new MetricLabel("name", "tcp_out_segs"));
        STARROCKS_METRIC_REGISTER.addMetric(tpcOutSegs);
    }

    private static void initProcessMemoryMetrics() {
        // What the old generation holds once the garbage in it is gone, as opposed to jvm_old_size_bytes,
        // which is its usage at the moment of the scrape. Shown for diagnosis only.
        GaugeMetric<Long> heapActualSize = new GaugeMetric<Long>(
                HEAP_ACTUAL_SIZE_BYTES, MetricUnit.BYTES,
                "bytes the old generation still held when the last GC that collected it ended") {
            @Override
            public Long getValue() {
                return heapUsage.getUsedBytes();
            }
        };
        STARROCKS_METRIC_REGISTER.addMetric(heapActualSize);

        // heap_actual_size_bytes over the maximum heap size. A percentage between 0 and 100 rather than a
        // fraction: information_schema.fe_metrics keeps only the integer part of a value.
        GaugeMetric<Double> heapMemoryRatio = new GaugeMetric<Double>(
                HEAP_MEMORY_RATIO, MetricUnit.PERCENT,
                "heap_actual_size_bytes as a percentage of the maximum heap size") {
            @Override
            public Double getValue() {
                return heapUsage.getUsedPercent();
            }
        };
        STARROCKS_METRIC_REGISTER.addMetric(heapMemoryRatio);

        // The whole process: its resident set size, by itself and against the memory it may use, which is
        // the limit of its cgroup or else the physical memory. This covers what the two heap metrics can
        // not see, the memory outside the heap.
        GaugeMetric<Long> processMemoryBytes = new GaugeMetric<Long>(
                PROCESS_MEMORY_BYTES, MetricUnit.BYTES,
                "resident set size of the FE process") {
            @Override
            public Long getValue() {
                return processUsage.getUsedBytes();
            }
        };
        STARROCKS_METRIC_REGISTER.addMetric(processMemoryBytes);

        GaugeMetric<Double> processMemoryRatio = new GaugeMetric<Double>(
                PROCESS_MEMORY_RATIO, MetricUnit.PERCENT,
                "resident set size of the FE process as a percentage of its memory limit") {
            @Override
            public Double getValue() {
                return processUsage.getUsedPercent();
            }
        };
        STARROCKS_METRIC_REGISTER.addMetric(processMemoryRatio);
    }

    private static void initCloneMetrics() {
        // gauge metrics
        // scheduled tablet num
        Metric<Long> scheduledTabletNum = new LeaderAwareGaugeMetricLong(
                "scheduled_tablet_num", MetricUnit.NOUNIT, "number of tablets being scheduled") {
            @Override
            public Long getValueLeader() {
                return (long) GlobalStateMgr.getCurrentState().getTabletScheduler().getTotalNum();
            }
        };
        STARROCKS_METRIC_REGISTER.addMetric(scheduledTabletNum);

        // scheduled pending tablet num
        for (TabletSchedCtx.Type schedType : TabletSchedCtx.Type.values()) {
            Metric<Long> scheduledPendingTabletNum = new LeaderAwareGaugeMetricLong(
                    "scheduled_pending_tablet_num", MetricUnit.NOUNIT, "number of pending tablets being scheduled") {
                @Override
                public Long getValueLeader() {
                    return GlobalStateMgr.getCurrentState().getTabletScheduler().getPendingNum(schedType);
                }
            };
            scheduledPendingTabletNum.addLabel(new MetricLabel("type", schedType.name()));
            STARROCKS_METRIC_REGISTER.addMetric(scheduledPendingTabletNum);
        }

        // scheduled running tablet num
        for (TabletSchedCtx.Type schedType : TabletSchedCtx.Type.values()) {
            Metric<Long> scheduledRunningTabletNum = new LeaderAwareGaugeMetricLong(
                    "scheduled_running_tablet_num", MetricUnit.NOUNIT, "number of running tablets being scheduled") {
                @Override
                public Long getValueLeader() {
                    return GlobalStateMgr.getCurrentState().getTabletScheduler().getRunningNum(schedType);
                }
            };
            scheduledRunningTabletNum.addLabel(new MetricLabel("type", schedType.name()));
            STARROCKS_METRIC_REGISTER.addMetric(scheduledRunningTabletNum);
        }

        // counter metrics
        // clone task total
        TabletSchedulerStat stat = GlobalStateMgr.getCurrentState().getTabletScheduler().getStat();
        LeaderAwareCounterMetric cloneTaskTotal = new LeaderAwareCounterMetricExternalLong(
                "clone_task_total", MetricUnit.REQUESTS, "total clone task", stat.counterCloneTask);
        STARROCKS_METRIC_REGISTER.addMetric(cloneTaskTotal);

        // clone task success
        LeaderAwareCounterMetric cloneTaskSuccess = new LeaderAwareCounterMetricExternalLong(
                "clone_task_success", MetricUnit.REQUESTS, "success clone task", stat.counterCloneTaskSucceeded);
        STARROCKS_METRIC_REGISTER.addMetric(cloneTaskSuccess);

        // clone task copy bytes
        LeaderAwareCounterMetric cloneTaskInterNodeCopyBytes = new LeaderAwareCounterMetricExternalLong(
                "clone_task_copy_bytes", MetricUnit.BYTES, "clone task copy bytes", stat.counterCloneTaskInterNodeCopyBytes);
        cloneTaskInterNodeCopyBytes.addLabel(new MetricLabel("type", BalanceStat.INTER_NODE));
        STARROCKS_METRIC_REGISTER.addMetric(cloneTaskInterNodeCopyBytes);

        LeaderAwareCounterMetric cloneTaskIntraNodeCopyBytes = new LeaderAwareCounterMetricExternalLong(
                "clone_task_copy_bytes", MetricUnit.BYTES, "clone task copy bytes", stat.counterCloneTaskIntraNodeCopyBytes);
        cloneTaskIntraNodeCopyBytes.addLabel(new MetricLabel("type", BalanceStat.INTRA_NODE));
        STARROCKS_METRIC_REGISTER.addMetric(cloneTaskIntraNodeCopyBytes);

        // clone task copy duration
        LeaderAwareCounterMetric cloneTaskInterNodeCopyDurationMs = new LeaderAwareCounterMetricExternalLong(
                "clone_task_copy_duration_ms", MetricUnit.MILLISECONDS, "clone task copy duration ms",
                stat.counterCloneTaskInterNodeCopyDurationMs);
        cloneTaskInterNodeCopyDurationMs.addLabel(new MetricLabel("type", BalanceStat.INTER_NODE));
        STARROCKS_METRIC_REGISTER.addMetric(cloneTaskInterNodeCopyDurationMs);

        LeaderAwareCounterMetric cloneTaskIntraNodeCopyDurationMs = new LeaderAwareCounterMetricExternalLong(
                "clone_task_copy_duration_ms", MetricUnit.MILLISECONDS, "clone task copy duration ms",
                stat.counterCloneTaskIntraNodeCopyDurationMs);
        cloneTaskIntraNodeCopyDurationMs.addLabel(new MetricLabel("type", BalanceStat.INTRA_NODE));
        STARROCKS_METRIC_REGISTER.addMetric(cloneTaskIntraNodeCopyDurationMs);
    }

    private static void registerEditLogRetainedMetrics(JournalType journalType) {
        RetainedJournalState state = RETAINED_JOURNAL_STATES.get(journalType);
        Metric<Long> count = new LeaderAwareGaugeMetricLong(
                "edit_log_retained", MetricUnit.OPERATIONS, "number of retained edit logs") {
            @Override
            public Long getValueLeader() {
                return state.getCount();
            }
        };
        count.addLabel(new MetricLabel("journal", journalType.getMetricLabel()));
        STARROCKS_METRIC_REGISTER.addMetric(count);

        Metric<Long> bytes = new LeaderAwareGaugeMetricLong(
                "edit_log_retained_bytes_estimate", MetricUnit.BYTES, "estimated retained edit log bytes") {
            @Override
            public Long getValueLeader() {
                return state.getEstimatedBytes();
            }
        };
        bytes.addLabel(new MetricLabel("journal", journalType.getMetricLabel()));
        STARROCKS_METRIC_REGISTER.addMetric(bytes);
    }

    public static void initializeEditLogRetained(
            JournalType journalType, long minJournalId, long maxJournalId) {
        RETAINED_JOURNAL_STATES.get(journalType).initialize(minJournalId, maxJournalId);
    }

    public static void recordEditLogBatch(
            JournalType journalType, long lastJournalId, long count, long bytes) {
        RETAINED_JOURNAL_STATES.get(journalType).record(lastJournalId, count, bytes);
    }

    public static void updateEditLogRetainedMinJournalId(JournalType journalType, long minJournalId) {
        RETAINED_JOURNAL_STATES.get(journalType).updateMinJournalId(minJournalId);
    }

    public static long getEditLogRetainedCount(JournalType journalType) {
        return RETAINED_JOURNAL_STATES.get(journalType).getCount();
    }

    public static long getEditLogRetainedBytesEstimate(JournalType journalType) {
        return RETAINED_JOURNAL_STATES.get(journalType).getEstimatedBytes();
    }

    private static final class RetainedJournalState {
        private long minJournalId = -1L;
        private long maxJournalId = -1L;
        private long observedCount;
        private long observedBytes;

        private synchronized void initialize(long minJournalId, long maxJournalId) {
            this.minJournalId = minJournalId;
            this.maxJournalId = maxJournalId;
            observedCount = 0L;
            observedBytes = 0L;
        }

        private synchronized void record(long lastJournalId, long count, long bytes) {
            if (count <= 0L) {
                return;
            }
            if (minJournalId < 0L) {
                minJournalId = lastJournalId - count + 1L;
            }
            maxJournalId = Math.max(maxJournalId, lastJournalId);
            observedCount += count;
            observedBytes += bytes;
        }

        private synchronized void updateMinJournalId(long minJournalId) {
            this.minJournalId = minJournalId;
        }

        private synchronized long getCount() {
            return minJournalId < 0L || maxJournalId < minJournalId
                    ? 0L : maxJournalId - minJournalId + 1L;
        }

        private synchronized long getEstimatedBytes() {
            long count = getCount();
            if (count == 0L) {
                return 0L;
            }
            if (observedCount == 0L) {
                return -1L;
            }
            double estimate = (double) count * observedBytes / observedCount;
            return estimate >= Long.MAX_VALUE ? Long.MAX_VALUE : Math.round(estimate);
        }
    }

    // to generate the metrics related to tablets of each backend
    // this metric is reentrant, so that we can add or remove metric along with the backend add or remove
    // at runtime.
    public static void generateBackendsTabletMetrics() {
        // remove all previous 'tablet' metric
        STARROCKS_METRIC_REGISTER.removeMetrics(TABLET_NUM);
        STARROCKS_METRIC_REGISTER.removeMetrics(TABLET_MAX_COMPACTION_SCORE);

        SystemInfoService infoService = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();

        for (Long beId : infoService.getBackendIds(false)) {
            Backend be = infoService.getBackend(beId);
            if (be == null) {
                continue;
            }

            // tablet number of each backend
            Metric<Long> tabletNum = new LeaderAwareGaugeMetricLong(TABLET_NUM,
                    MetricUnit.NOUNIT, "tablet number") {
                @Override
                public Long getValueLeader() {
                    return invertedIndex.getTabletNumByBackendId(beId);
                }
            };
            tabletNum.addLabel(new MetricLabel("backend",
                    NetUtils.getHostPortInAccessibleFormat(be.getHost(), be.getHeartbeatPort())));
            STARROCKS_METRIC_REGISTER.addMetric(tabletNum);

            // max compaction score of tablets on each backend
            Metric<Long> tabletMaxCompactionScore = new LeaderAwareGaugeMetricLong(
                    TABLET_MAX_COMPACTION_SCORE, MetricUnit.NOUNIT, "tablet max compaction score") {
                @Override
                public Long getValueLeader() {
                    return be.getTabletMaxCompactionScore();
                }
            };
            tabletMaxCompactionScore.addLabel(new MetricLabel("backend",
                    NetUtils.getHostPortInAccessibleFormat(be.getHost(), be.getHeartbeatPort())));
            STARROCKS_METRIC_REGISTER.addMetric(tabletMaxCompactionScore);

        } // end for backends

        if (!RunMode.isSharedDataMode()) {
            return;
        }
        StarOSAgent starOsAgent = GlobalStateMgr.getCurrentState().getStarOSAgent();

        for (Long cnId : infoService.getComputeNodeIds(false)) {
            ComputeNode cn = infoService.getComputeNode(cnId);
            if (cn == null) {
                continue;
            }

            // tablet number of each compute node
            Metric<Long> tabletNum = new LeaderAwareGaugeMetricLong(TABLET_NUM,
                    MetricUnit.NOUNIT, "tablet number") {
                @Override
                public Long getValueLeader() {
                    ComputeNode cn = infoService.getComputeNode(cnId);
                    if (cn == null) {
                        return 0L;
                    }
                    String workerAddr = cn.getHost() + ":" + cn.getStarletPort();
                    return starOsAgent.getWorkerTabletNum(workerAddr);
                }
            };
            tabletNum.addLabel(new MetricLabel("backend",
                    NetUtils.getHostPortInAccessibleFormat(cn.getHost(), cn.getHeartbeatPort())));
            STARROCKS_METRIC_REGISTER.addMetric(tabletNum);

        } // end for compute nodes
    }

    public static void updateMemoryUsageMetrics() {
        if (GAUGE_MEMORY_USAGE_STATS.size() ==
                MemoryUsageTracker.MEMORY_USAGE.values().stream().mapToInt(Map::size).sum()) {
            return;
        }

        List<GaugeMetricImpl<Long>> memoryUsageGauges = new ArrayList<>();
        List<GaugeMetricImpl<Long>> objectCountGauges = new ArrayList<>();
        MemoryUsageTracker.MEMORY_USAGE.forEach((moduleName, module) -> {
            if (module != null) {
                module.forEach((className, memoryState) -> {
                    GaugeMetricImpl<Long> metricBytes =
                            new GaugeMetricImpl<>("memory_usage", MetricUnit.BYTES,
                                    "The bytes of module");
                    metricBytes.addLabel(new MetricLabel("module", moduleName));
                    metricBytes.addLabel(new MetricLabel("className", className));
                    metricBytes.setValue(memoryState.getCurrentConsumption());
                    memoryUsageGauges.add(metricBytes);

                    Map<String, Long> counterMap = memoryState.getCounterMap();
                    counterMap.forEach((name, value) -> {
                        GaugeMetricImpl<Long> metricCount =
                                new GaugeMetricImpl<>("object_count", MetricUnit.NOUNIT,
                                        "The count of object");
                        metricCount.addLabel(new MetricLabel("module", moduleName));
                        metricCount.addLabel(new MetricLabel("className", className));
                        metricCount.addLabel(new MetricLabel("objectName", name));
                        metricCount.setValue(value);
                        objectCountGauges.add(metricCount);
                    });
                });

            }
        });

        GAUGE_MEMORY_USAGE_STATS = memoryUsageGauges;
        GAUGE_OBJECT_COUNT_STATS = objectCountGauges;
    }

    public static void updateRoutineLoadProcessMetrics() {
        List<RoutineLoadJob> jobs = GlobalStateMgr.getCurrentState().getRoutineLoadMgr().getRoutineLoadJobByState(
                Sets.newHashSet(RoutineLoadJob.JobState.NEED_SCHEDULE,
                        RoutineLoadJob.JobState.PAUSED,
                        RoutineLoadJob.JobState.RUNNING));

        List<RoutineLoadJob> allKafkaJobs = jobs.stream()
                .filter(job -> (job instanceof KafkaRoutineLoadJob)
                        && ((KafkaProgress) job.getProgress()).hasPartition())
                .collect(Collectors.toList());

        if (allKafkaJobs.size() <= 0) {
            return;
        }

        Map<Long, List<RoutineLoadJob>> kafkaJobsMp = allKafkaJobs.stream().collect(
                Collectors.groupingBy(RoutineLoadJob::getWarehouseId)
        );

        List<LeaderAwareGaugeMetric<Long>> routineLoadLags = new ArrayList<>();

        // get all partitions offset in a batch api
        final WarehouseManager warehouseManager = GlobalStateMgr.getCurrentState().getWarehouseMgr();
        for (Map.Entry<Long, List<RoutineLoadJob>> entry : kafkaJobsMp.entrySet()) {
            long warehouseId = entry.getKey();
            List<RoutineLoadJob> kafkaJobs = entry.getValue();

            List<PKafkaOffsetProxyRequest> requests = new ArrayList<>();

            final CRAcquireContext acquireContext = CRAcquireContext.of(warehouseId);
            ComputeResource computeResource = WarehouseManager.DEFAULT_RESOURCE;
            try {
                computeResource = warehouseManager.acquireComputeResource(acquireContext);
            } catch (Exception e) {
                LOG.warn("acquire compute resource failed for warehouse: {}, error: {}", warehouseId, e.getMessage());
                return;
            }

            for (RoutineLoadJob job : kafkaJobs) {
                KafkaRoutineLoadJob kJob = (KafkaRoutineLoadJob) job;
                try {
                    kJob.convertCustomProperties(false);
                } catch (DdlException e) {
                    LOG.warn("convert custom properties failed", e);
                    return;
                }
                PKafkaOffsetProxyRequest offsetProxyRequest = new PKafkaOffsetProxyRequest();
                offsetProxyRequest.kafkaInfo = KafkaUtil.genPKafkaLoadInfo(kJob.getBrokerList(), kJob.getTopic(),
                        ImmutableMap.copyOf(kJob.getConvertedCustomProperties()), computeResource);
                offsetProxyRequest.partitionIds = new ArrayList<>(
                        ((KafkaProgress) kJob.getProgress()).getPartitionIdToOffset().keySet());
                requests.add(offsetProxyRequest);
            }

            List<PKafkaOffsetProxyResult> offsetProxyResults;
            try {
                offsetProxyResults = KafkaUtil.getBatchOffsets(requests);
            } catch (StarRocksException e) {
                LOG.warn("get batch offsets failed", e);
                return;
            }

            for (int i = 0; i < kafkaJobs.size(); i++) {
                KafkaRoutineLoadJob kJob = (KafkaRoutineLoadJob) kafkaJobs.get(i);
                ImmutableMap<Integer, Long> partitionIdToProgress =
                        ((KafkaProgress) kJob.getProgress()).getPartitionIdToOffset();

                // offset of partitionIds[i] is beginningOffsets[i] and latestOffsets[i]
                List<Integer> partitionIds = offsetProxyResults.get(i).partitionIds;
                List<Long> beginningOffsets = offsetProxyResults.get(i).beginningOffsets;
                List<Long> latestOffsets = offsetProxyResults.get(i).latestOffsets;

                long maxLag = Long.MIN_VALUE;
                for (int j = 0; j < partitionIds.size(); j++) {
                    int partitionId = partitionIds.get(j);
                    if (!partitionIdToProgress.containsKey(partitionId)) {
                        continue;
                    }
                    long progress = partitionIdToProgress.get(partitionId);
                    if (progress == KafkaProgress.OFFSET_BEGINNING_VAL) {
                        progress = beginningOffsets.get(j);
                    }

                    maxLag = Math.max(latestOffsets.get(j) - progress, maxLag);
                }
                if (maxLag >= Config.min_routine_load_lag_for_metrics) {
                    long finalMaxLag = maxLag;
                    LeaderAwareGaugeMetric<Long> metric = new LeaderAwareGaugeMetricLong("routine_load_max_lag_of_partition",
                            MetricUnit.NOUNIT, "routine load kafka lag") {
                        @Override
                        public Long getValueLeader() {
                            return finalMaxLag;
                        }
                    };
                    metric.addLabel(new MetricLabel("job_name", kJob.getName()));
                    routineLoadLags.add(metric);
                }
            }
        }

        GAUGE_ROUTINE_LOAD_LAGS = routineLoadLags;
    }

    public static synchronized String getMetric(MetricVisitor visitor, MetricsAction.RequestParams requestParams) {
        if (!hasInit) {
            return "";
        }

        // update the metrics first
        updateMetrics();

        // jvm
        JvmStatCollector jvmStatCollector = new JvmStatCollector();
        JvmStats jvmStats = jvmStatCollector.stats();
        visitor.visitJvm(jvmStats);

        // starrocks metrics
        List<Metric> metrics = STARROCKS_METRIC_REGISTER.getMetrics();
        // group metrics by name so that the same metric name will be visited together
        Map<String, List<Metric>> groupedMetrics = metrics.stream().collect(Collectors.groupingBy(Metric::getName));
        for (Map.Entry<String, List<Metric>> entry : groupedMetrics.entrySet()) {
            for (Metric metric : entry.getValue()) {
                visitor.visit(metric);
            }
        }

        // database metrics
        collectDatabaseMetrics(visitor);

        // table metrics
        if (requestParams.isCollectTableMetrics()) {
            collectTableMetrics(visitor, requestParams.isMinifyTableMetrics());
        }

        // materialized view metrics
        if (requestParams.isCollectMVMetrics()) {
            MaterializedViewMetricsRegistry.collectMaterializedViewMetrics(visitor, requestParams.isMinifyMVMetrics());
        }

        // global MV count: low-cardinality, always emitted (not gated by the per-MV metrics auth above)
        MaterializedViewMetricsRegistry.collectGlobalMvCount(visitor);
        // global MV refresh gauges: low-cardinality, always emitted (not gated by the per-MV metrics auth above)
        MaterializedViewMetricsRegistry.collectGlobalGauges(visitor);
        // global MV refresh duration histogram: low-cardinality, always emitted (not gated like per-MV histograms)
        MaterializedViewMetricsRegistry.collectGlobalDurationHistograms(visitor);

        // histogram
        SortedMap<String, Histogram> histograms = METRIC_REGISTER.getHistograms();
        for (Map.Entry<String, Histogram> entry : histograms.entrySet()) {
            visitor.visitHistogram(entry.getKey(), entry.getValue());
        }
        ResourceGroupMetricMgr.visitQueryLatency();

        // collect routine load process metrics
        if (Config.enable_routine_load_lag_metrics) {
            collectRoutineLoadProcessMetrics(visitor);
        }

        // ADD: Collect Kafka routine load lag time metrics
        RoutineLoadLagTimeMetricMgr.getInstance().collectRoutineLoadLagTimeMetrics(visitor);

        if (Config.memory_tracker_enable) {
            collectMemoryUsageMetrics(visitor);
        }

        // collect warehouse metrics
        if (Config.enable_collect_warehouse_metrics) {
            BaseSlotManager slotManager = GlobalStateMgr.getCurrentState().getSlotManager();
            slotManager.collectWarehouseMetrics(visitor);
        }

        // collect http metrics
        HttpMetricRegistry.getInstance().visit(visitor);

        // collect connection metrics
        collectConnectionMetrics(visitor, requestParams.isCollectUserConnMetrics());

        // collect runnning txns of per db
        collectDbRunningTxnMetrics(visitor);

        // collect starmgr related metrics as well
        StarMgrServer.getCurrentState().visitMetrics(visitor);

        // collect brpc pool metrics
        collectBrpcMetrics(visitor);

        // collect merge commit metrics
        MergeCommitMetricRegistry.getInstance().visit(visitor);

        TransactionMetricRegistry.getInstance().report(visitor);

        AlterMetricRegistry.getInstance().report(visitor);

        // node info
        visitor.getNodeInfo();
        return visitor.build();
    }

    // update some metrics to make a ready to be visited
    private static void updateMetrics() {
        SYSTEM_METRICS.update();
        heapUsage = ProcessMemoryStats.getInstance().getHeapUsage();
        processUsage = ProcessMemoryStats.getInstance().getProcessUsage();
    }

    // collect table-level metrics
    private static void collectTableMetrics(MetricVisitor visitor, boolean minifyTableMetrics) {
        if (!Config.enable_table_metrics_collect) {
            return;
        }
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        List<String> dbNames = globalStateMgr.getLocalMetastore().listDbNames(new ConnectContext());
        for (String dbName : dbNames) {
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbName);
            if (null == db) {
                continue;
            }

            // NOTE: avoid holding database lock here, since we only read all tables, and immutable fields of table
            for (Table table : GlobalStateMgr.getCurrentState().getLocalMetastore().getTables(db.getId())) {
                long tableId = table.getId();
                String tableName = table.getName();

                if (table.isNativeTableOrMaterializedView()) {
                    // table size metrics
                    GaugeMetric<Long> tableSizeBytesTotal = new GaugeMetric<Long>("table_size_bytes",
                            MetricUnit.BYTES, "total size of table in bytes") {
                        @Override
                        public Long getValue() {
                            OlapTable olapTable = (OlapTable) table;
                            return olapTable.getDataSize();
                        }
                    };
                    tableSizeBytesTotal.addLabel(new MetricLabel("db_name", dbName))
                            .addLabel(new MetricLabel("tbl_name", tableName))
                            .addLabel(new MetricLabel("tbl_id", String.valueOf(tableId)));
                    visitor.visit(tableSizeBytesTotal);
                }

                TableMetricsEntity entity = TableMetricsRegistry.getInstance().getMetricsEntity(tableId);
                for (Metric m : entity.getMetrics()) {
                    if (minifyTableMetrics && (null == m.getValue() ||
                            (MetricType.COUNTER == m.type && (Long) m.getValue() == 0L))) {
                        continue;
                    }
                    m.addLabel(new MetricLabel("db_name", dbName))
                            .addLabel(new MetricLabel("tbl_name", tableName))
                            .addLabel(new MetricLabel("tbl_id", String.valueOf(tableId)));
                    visitor.visit(m);
                }
            }
        }
    }

    private static void collectDatabaseMetrics(MetricVisitor visitor) {
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        List<String> dbNames = globalStateMgr.getLocalMetastore().listDbNames(new ConnectContext());
        GaugeMetricImpl<Integer> databaseNum = new GaugeMetricImpl<>(
                "database_num", MetricUnit.OPERATIONS, "count of database");
        GaugeMetricImpl<Long> totalSize = new GaugeMetricImpl<>(
                "total_data_size_bytes", MetricUnit.BYTES, "total size of all databases approximately in bytes");
        int dbNum = 0;
        long dbDataSizeTotal = 0;
        for (String dbName : dbNames) {
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbName);
            if (null == db) {
                continue;
            }
            dbNum++;
            dbDataSizeTotal += db.usedDataQuotaBytes.get();
            GaugeMetricImpl<Integer> tableNum = new GaugeMetricImpl<>(
                    "table_num", MetricUnit.OPERATIONS, "count of table");
            tableNum.setValue(db.getTableNumber());
            tableNum.addLabel(new MetricLabel("db_name", dbName));
            visitor.visit(tableNum);

            GaugeMetric<Long> dbSizeBytesTotal = new GaugeMetric<Long>("db_size_bytes",
                    MetricUnit.BYTES, "total size of db in bytes") {
                @Override
                public Long getValue() {
                    return db.usedDataQuotaBytes.get();
                }
            };
            dbSizeBytesTotal.addLabel(new MetricLabel("db_name", dbName));
            visitor.visit(dbSizeBytesTotal);
        }
        databaseNum.setValue(dbNum);
        totalSize.setValue(dbDataSizeTotal);
        visitor.visit(databaseNum);
        visitor.visit(totalSize);
    }

    private static void collectBrpcMetrics(MetricVisitor visitor) {
        try {
            MBeanServer mBeanServer = ManagementFactory.getPlatformMBeanServer();
            ObjectName pattern = new ObjectName("org.apache.commons.pool2:type=GenericObjectPool,name=*");
            Set<ObjectName> objectNames = mBeanServer.queryNames(pattern, null);
            if (objectNames.size() == 0) {
                LOG.warn("failed to get GenericObjectPoolMXBean");
                return;
            }
            String[] attrNames = new String[] {"NumActive", "NumIdle", "NumWaiters", "BorrowedCount",
                    "ReturnedCount", "CreatedCount", "DestroyedCount", "MeanActiveTimeMillis", "MeanIdleTimeMillis",
                    "MeanBorrowWaitTimeMillis"};
            for (ObjectName objectName : objectNames) {
                String name = objectName.getKeyProperty("name");
                AttributeList attrs = mBeanServer.getAttributes(objectName, attrNames);
                if (attrs.size() != attrNames.length) {
                    LOG.warn("failed to get GenericObjectPoolMXBean attributes, attrs.size={}, attrNames.size={}",
                            attrs.size(), attrNames.length);
                    return;
                }
                for (int i = 0; i < attrs.size(); i++) {
                    String attrName = attrNames[i];
                    Object attr = ((Attribute) attrs.get(i)).getValue();
                    if (attr instanceof Integer) {
                        GaugeMetricImpl<Integer> metric = new GaugeMetricImpl<>(
                                "brpc_pool_" + attrName.toLowerCase(), MetricUnit.NOUNIT, "brpc pool " + attrName);
                        metric.addLabel(new MetricLabel("name", name));
                        metric.setValue((Integer) attr);
                        visitor.visit(metric);
                    } else if (attr instanceof Long) {
                        GaugeMetricImpl<Long> metric = new GaugeMetricImpl<>(
                                "brpc_pool_" + attrName.toLowerCase(), MetricUnit.NOUNIT, "brpc pool " + attrName);
                        metric.addLabel(new MetricLabel("name", name));
                        metric.setValue((Long) attr);
                        visitor.visit(metric);
                    }
                }
            }
        } catch (Throwable e) {
            LOG.warn("failed to collect brpc metrics", e);
        }
    }

    private static void collectRoutineLoadProcessMetrics(MetricVisitor visitor) {
        for (Metric<Long> metric : GAUGE_ROUTINE_LOAD_LAGS) {
            visitor.visit(metric);
        }
    }

    private static void collectMemoryUsageMetrics(MetricVisitor visitor) {
        for (GaugeMetricImpl<Long> metric : GAUGE_MEMORY_USAGE_STATS) {
            visitor.visit(metric);
        }
        for (GaugeMetricImpl<Long> metric : GAUGE_OBJECT_COUNT_STATS) {
            visitor.visit(metric);
        }
    }

    private static void collectConnectionMetrics(MetricVisitor visitor, boolean collectUserConnMetrics) {
        if (collectUserConnMetrics) {
            ExecuteEnv.getInstance().getScheduler().getUserConnectionMap().forEach((user, count) -> {
                GaugeMetricImpl<Integer> metric = new GaugeMetricImpl<>("connection_total",
                        MetricUnit.CONNECTIONS, "total connection");
                metric.addLabel(new MetricLabel("user", user));
                metric.setValue(count.get());
                visitor.visit(metric);
            });
        } else {
            GaugeMetricImpl<Integer> metric = new GaugeMetricImpl<>("connection_total",
                    MetricUnit.CONNECTIONS, "total connections");
            metric.setValue(ExecuteEnv.getInstance().getScheduler().getConnectionNum());
            visitor.visit(metric);
        }
    }

    // collect running txns of per db
    private static void collectDbRunningTxnMetrics(MetricVisitor visitor) {
        Map<Long, DatabaseTransactionMgr> dbIdToDatabaseTransactionMgrs =
                GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getAllDatabaseTransactionMgrs();
        for (DatabaseTransactionMgr mgr : dbIdToDatabaseTransactionMgrs.values()) {
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(mgr.getDbId());
            if (null == db) {
                continue;
            }
            LeaderAwareGaugeMetric<Integer> txnNum = new LeaderAwareGaugeMetricInteger("txn_running", MetricUnit.NOUNIT,
                    "number of running transactions") {
                @Override
                public Integer getValueLeader() {
                    return mgr.getRunningTxnNums();
                }
            };
            txnNum.addLabel(new MetricLabel("db", db.getFullName()));
            visitor.visit(txnNum);

            LeaderAwareGaugeMetric<Long> maxCommittedPendingPublish = new LeaderAwareGaugeMetricLong(
                    "txn_max_committed_pending_publish_ms", MetricUnit.MILLISECONDS,
                    "max time in milliseconds that a transaction has been sitting in committed status "
                            + "pending publish to visible") {
                @Override
                public Long getValueLeader() {
                    return mgr.getMaxCommittedTxnPendingPublishMs(System.currentTimeMillis());
                }
            };
            maxCommittedPendingPublish.addLabel(new MetricLabel("db", db.getFullName()));
            visitor.visit(maxCommittedPendingPublish);
        }
    }

    public static synchronized List<Metric> getMetricsByName(String name) {
        return STARROCKS_METRIC_REGISTER.getMetricsByName(name);
    }

    public static void addMetric(Metric<?> metric) {
        init();
        STARROCKS_METRIC_REGISTER.addMetric(metric);
    }
}
