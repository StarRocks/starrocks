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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/common/Config.java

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

package com.starrocks.common;

import com.starrocks.authentication.SecurityIntegration;
import com.starrocks.catalog.LocalTablet;
import com.starrocks.catalog.Replica;
import com.starrocks.qe.scheduler.slot.QueryQueueOptions;
import com.starrocks.qe.scheduler.slot.SlotEstimatorFactory;
import com.starrocks.statistic.sample.NDVEstimator;

import static java.lang.Math.max;
import static java.lang.Runtime.getRuntime;

public class Config extends ConfigBase {

    /**
     *  STARROCKS_HOME is the root dir of starrocks installation.
     */
    public static final String STARROCKS_HOME_DIR = System.getenv("STARROCKS_HOME");

    /**
     * The max size of one sys log and audit log
     */
    @ConfField
    public static int log_roll_size_mb = 1024; // 1 GB

    /**
     * sys_log_dir:
     * This specifies FE log dir. FE will produce 2 kinds of log files:
     * fe.log:      all logs of FE process.
     * fe.warn.log  all WARNING and ERROR log of FE process.
     * <p>
     * sys_log_level:
     * INFO, WARNING, ERROR, FATAL
     * <p>
     * sys_log_roll_num:
     * Maximal FE log files to be kept within a sys_log_roll_interval.
     * default is 10, which means there will be at most 10 log files in a day
     * <p>
     * sys_log_verbose_modules:
     * Verbose modules. VERBOSE level is implemented by log4j DEBUG level.
     * eg:
     * sys_log_verbose_modules = com.starrocks.globalStateMgr
     * This will only print debug log of files in package com.starrocks.globalStateMgr and all its sub packages.
     * <p>
     * sys_log_roll_interval:
     * DAY:  log suffix is yyyyMMdd
     * HOUR: log suffix is yyyyMMddHH
     * <p>
     * sys_log_delete_age:
     * default is 7 days, if log's last modify time is 7 days ago, it will be deleted.
     * support format:
     * 7d      7 days
     * 10h     10 hours
     * 60m     60 mins
     * 120s    120 seconds
     * <p>
     * sys_log_roll_file_index:
     * Rollover file index strategy for fe.log/fe.warn.log: min, max, or nomax.
     * Default 'min'. With 'nomax' set sys_log_delete_count to bound disk usage.
     * <p>
     * sys_log_delete_count:
     * Hard cap on the number of retained rolled fe.log/fe.warn.log files (counted separately), enforced by the Delete
     * action. <= 0 disables the cap.
     * <p>
     * sys_log_enable_compress:
     *      default is false. if true, then compress fe.log & fe.warn.log by gzip
     */
    @ConfField
    public static String sys_log_dir = Config.STARROCKS_HOME_DIR + "/log";
    @ConfField
    public static String sys_log_level = "INFO";
    @ConfField
    public static int sys_log_roll_num = 10;
    @ConfField
    public static String[] sys_log_verbose_modules = {};
    @ConfField
    public static String sys_log_roll_interval = "DAY";
    @ConfField
    public static String sys_log_delete_age = "7d";
    @ConfField
    public static String sys_log_roll_file_index = "min";
    @ConfField
    public static int sys_log_delete_count = -1;
    @Deprecated
    @ConfField
    public static String sys_log_roll_mode = "SIZE-MB-1024";
    @ConfField
    public static boolean sys_log_enable_compress = false;
    @ConfField
    public static String[] sys_log_warn_modules = {};
    /**
     * Log to file by default. set to `true` if you want to log to console
     */
    @ConfField
    public static boolean sys_log_to_console = ((System.getenv("SYS_LOG_TO_CONSOLE") != null)
            ? System.getenv("SYS_LOG_TO_CONSOLE").trim().equals("1") : false);

    @ConfField(comment = "Log4j layout format. Valid choices: plaintext, json")
    public static String sys_log_format = "plaintext";

    @ConfField(comment = "Max length of a log line when using log4j json format," +
            " truncate string values longer than this specified limit. Default: 1MB")
    public static int sys_log_json_max_string_length = 1048576;

    @ConfField(comment = "Max length of a profile log line when using log4j json format," +
            " truncate string values longer than this specified limit. Default: 100MB")
    public static int sys_log_json_profile_max_string_length = 104857600;

    /**
     * audit_log_dir:
     * This specifies FE audit log dir.
     * Audit log fe.audit.log contains all requests with related infos such as user, host, cost, status, etc.
     * <p>
     * audit_log_roll_num:
     * Maximal FE audit log files to be kept within an audit_log_roll_interval.
     * <p>
     * audit_log_modules:
     * Slow query contains all queries which cost exceed *qe_slow_log_ms*
     * <p>
     * qe_slow_log_ms:
     * If the response time of a query exceed this threshold, it will be recorded in audit log as slow_query.
     * <p>
     * audit_log_roll_interval:
     * DAY:  log suffix is yyyyMMdd
     * HOUR: log suffix is yyyyMMddHH
     * <p>
     * audit_log_delete_age:
     * default is 30 days, if log's last modify time is 30 days ago, it will be deleted.
     * support format:
     * 7d      7 days
     * 10h     10 hours
     * 60m     60 mins
     * 120s    120 seconds
     * <p>
     * audit_log_roll_file_index:
     * Rollover file index strategy for fe.audit.log: min, max, or nomax.
     * Default 'min'. With 'nomax' set audit_log_delete_count to bound disk usage.
     * <p>
     * audit_log_delete_count:
     * Hard cap on the number of retained rolled fe.audit.log files, enforced by the Delete action.
     * <= 0 disables the cap.
     * <p>
     * audit_log_enable_compress:
     *      default is false. if true, then compress fe.audit.log by gzip
     */
    @ConfField
    public static boolean enable_audit_sql = true;
    @ConfField(mutable = true, comment = "Whether to emit BEFORE_QUERY audit events before each statement executes.")
    public static boolean audit_stmt_before_execute = false;
    @ConfField
    public static boolean enable_internal_sql = true;
    @ConfField
    public static boolean enable_sql_desensitize_in_log = false;
    @ConfField
    public static String audit_log_dir = Config.STARROCKS_HOME_DIR + "/log";
    @ConfField
    public static int audit_log_roll_num = 90;
    @ConfField
    public static String[] audit_log_modules = {"slow_query", "query"};
    @ConfField(mutable = true)
    public static long qe_slow_log_ms = 5000;
    @ConfField(mutable = true)
    public static boolean enable_qe_slow_log = true;
    @ConfField
    public static String audit_log_roll_interval = "DAY";
    @ConfField
    public static String audit_log_delete_age = "30d";
    @ConfField
    public static String audit_log_roll_file_index = "min";
    @ConfField
    public static int audit_log_delete_count = -1;
    @ConfField(mutable = true)
    public static boolean audit_log_json_format = false;
    @ConfField(mutable = true, comment = "Max number of scan entries an execution attempt records in the " +
            "ScanStats column of the audit log. An attempt with more scan nodes is marked scansTruncated.")
    public static int audit_scan_stats_max_scans = 1000;
    @ConfField(mutable = true, comment = "Max length of the error message recorded in the audit log, truncate " +
            "messages longer than this specified limit. Set to 0 to stop recording error messages. Default: 1024")
    public static int audit_log_error_message_max_length = 1024;
    @ConfField
    public static boolean audit_log_enable_compress = false;

    @ConfField(mutable = true)
    public static long slow_lock_threshold_ms = 3000L;

    /**
     * Minimum interval in milliseconds for the L2 slow-lock log tier — a full lock-info JSON line
     * without stack traces. The three slow-lock log tiers are throttled progressively (strictest
     * first): L1 full info + stacks ({@link #slow_lock_log_l1_stack_interval_ms}), L2 full info no
     * stacks (this), L3 plain-text brief ({@link #slow_lock_log_l3_brief_interval_ms}). Tune
     * {@code slow_lock_log_l3_brief_interval_ms < slow_lock_log_l2_info_interval_ms < slow_lock_log_l1_stack_interval_ms}.
     * Set to 0 or negative to disable the L2 gate (always admit a full-info line).
     *
     * Renamed from {@code slow_lock_log_every_ms} (kept as an alias for backward compatibility).
     */
    @ConfField(mutable = true, aliases = {"slow_lock_log_every_ms"})
    public static long slow_lock_log_l2_info_interval_ms = 3000L;

    @ConfField(mutable = true)
    public static int slow_lock_stack_trace_reserve_levels = 15;

    @ConfField(mutable = true)
    public static boolean slow_lock_print_stack = true;

    /**
     * Minimum interval in milliseconds between slow-lock stack-trace captures across log events.
     * Within a single event the decision is all-or-nothing for every owner. Only applies when
     * {@link #slow_lock_print_stack} is true. Setting this to 0 disables the rate limit (the
     * original behavior, every slow-lock event captures stacks).
     *
     * Capturing thread stacks invokes JVM safepoint operations that are expensive in large
     * clusters where slow-lock events fire frequently. This gate caps how often the costly
     * capture runs without suppressing the per-event warn log itself.
     */
    @ConfField(mutable = true)
    public static long slow_lock_log_l1_stack_interval_ms = 30000L;

    /**
     * Maximum number of waiter entries serialized into a single LockManager slow-lock log event.
     * Beyond this cap, the remaining waiters are summarized with a single "remain N waiters
     * omitted" trailer instead of being listed individually, to bound Gson serialization and
     * log-line size under extreme contention. Set to 0 or negative to disable the cap.
     */
    @ConfField(mutable = true)
    public static int slow_lock_max_waiter_count_to_log = 30;

    /**
     * Floor interval in milliseconds for the L3 slow-lock brief — a single plain-text warn
     * line (no JSON, no stack) emitted when the richer L1/L2 tiers are throttled. The brief is
     * emitted at most once per this interval: events arriving while the L3 gate is still closed are
     * suppressed, so this does NOT guarantee a line per event — it bounds the worst-case silence to
     * one brief interval during sustained contention. This is the loosest of the three
     * slow-lock log throttles and should be tuned smaller than {@link #slow_lock_log_l2_info_interval_ms}
     * (L2) which in turn is smaller than {@link #slow_lock_log_l1_stack_interval_ms} (L1):
     * {@code slow_lock_log_l3_brief_interval_ms < slow_lock_log_l2_info_interval_ms < slow_lock_log_l1_stack_interval_ms}.
     * Set to 0 or negative to make the brief unthrottled — then every otherwise-throttled
     * event leaves a line (predictable but potentially many per second under a storm).
     */
    @ConfField(mutable = true)
    public static long slow_lock_log_l3_brief_interval_ms = 1000L;

    @ConfField
    public static String custom_config_dir = "/conf";

    /*
     * internal log:
     * This specifies FE MV/Statistics log dir.
     * <p>
     * internal_log_roll_file_index:
     * Rollover file index strategy for fe.internal.log: min, max, or nomax.
     * Default 'min'. With 'nomax' set internal_log_delete_count to bound disk usage.
     * <p>
     * internal_log_delete_count:
     * Hard cap on the number of retained rolled fe.internal.log files, enforced by the Delete action.
     * <= 0 disables the cap.
     */
    @ConfField
    public static String internal_log_dir = Config.STARROCKS_HOME_DIR + "/log";
    @ConfField
    public static int internal_log_roll_num = 90;
    @ConfField
    public static String[] internal_log_modules = {"base", "statistic"};
    @ConfField
    public static String internal_log_roll_interval = "DAY";
    @ConfField
    public static String internal_log_delete_age = "7d";
    @ConfField
    public static String internal_log_roll_file_index = "min";
    @ConfField
    public static int internal_log_delete_count = -1;
    @ConfField(mutable = true)
    public static boolean internal_log_json_format = false;

    /**
     * dump_log_roll_num:
     * Maximal FE dump log files to be kept within a dump_log_roll_interval.
     * fe.dump.log is written to sys_log_dir (same directory as fe.log).
     * <p>
     * dump_log_modules:
     * Dump information for an abnormal query.
     * <p>
     * dump_log_roll_interval:
     * DAY:  log suffix is yyyyMMdd
     * HOUR: log suffix is yyyyMMddHH
     * <p>
     * dump_log_delete_age:
     * default is 7 days, if log's last modify time is 7 days ago, it will be deleted.
     * support format:
     * 7d      7 days
     * 10h     10 hours
     * 60m     60 mins
     * 120s    120 seconds
     * <p>
     * dump_log_roll_file_index:
     * Rollover file index strategy for fe.dump.log: min, max, or nomax.
     * Default 'min'. With 'nomax' set dump_log_delete_count to bound disk usage.
     * <p>
     * dump_log_delete_count:
     * Hard cap on the number of retained rolled fe.dump.log files, enforced by the Delete action.
     * <= 0 disables the cap.
     */
    @ConfField
    public static int dump_log_roll_num = 10;
    @ConfField
    public static String[] dump_log_modules = {"query"};
    @ConfField
    public static String dump_log_roll_interval = "DAY";
    @ConfField
    public static String dump_log_delete_age = "7d";
    @ConfField
    public static String dump_log_roll_file_index = "min";
    @ConfField
    public static int dump_log_delete_count = -1;

    /**
     * plan_log_roll_num:
     * Maximal FE plan log files to be kept within a plan_log_roll_interval.
     * fe.plan.log is written to sys_log_dir (same directory as fe.log).
     * <p>
     * plan_log_roll_interval:
     * DAY:  log suffix is yyyyMMdd
     * HOUR: log suffix is yyyyMMddHH
     * <p>
     * plan_log_delete_age:
     * default is 7 days, if log's last modify time is 7 days ago, it will be deleted.
     * support format:
     * 7d      7 days
     * 10h     10 hours
     * 60m     60 mins
     * 120s    120 seconds
     * <p>
     * plan_log_roll_file_index:
     * Rollover file index strategy for fe.plan.log: min, max, or nomax.
     * Default 'min'. With 'nomax' set plan_log_delete_count to bound disk usage.
     * <p>
     * plan_log_delete_count:
     * Hard cap on the number of retained rolled fe.plan.log files, enforced by the Delete action.
     * <= 0 disables the cap.
     */
    @ConfField
    public static int plan_log_roll_num = 10;
    @ConfField
    public static String plan_log_roll_interval = "DAY";
    @ConfField
    public static String plan_log_delete_age = "7d";
    @ConfField
    public static String plan_log_roll_file_index = "min";
    @ConfField
    public static int plan_log_delete_count = -1;

    /**
     * big_query_log_dir:
     * This specifies FE big query log dir.
     * Dump log fe.big_query.log contains all information about big query.
     * The structure of each log record is very similar to the audit log.
     * If the cpu cost of a query exceeds big_query_log_cpu_second_threshold,
     * or scan rows exceeds big_query_log_scan_rows_threshold,
     * or scan bytes exceeds big_query_log_scan_bytes_threshold,
     * we will consider it as a big query.
     * These thresholds are defined by the user.
     * <p>
     * big_query_log_roll_num:
     * Maximal FE log files to be kept within a big_query_log_roll_interval.
     * <p>
     * big_query_log_modules:
     * Information for all big queries.
     * <p>
     * big_query_log_roll_interval:
     * DAY:  log suffix is yyyyMMdd
     * HOUR: log suffix is yyyyMMddHH
     * <p>
     * big_query_log_delete_age:
     * default is 7 days, if log's last modify time is 7 days ago, it will be deleted.
     * support format:
     * 7d      7 days
     * 10h     10 hours
     * 60m     60 mins
     * 120s    120 seconds
     * <p>
     * big_query_log_roll_file_index:
     * Rollover file index strategy for fe.big_query.log: min, max, or nomax.
     * Default 'min'. With 'nomax' set big_query_log_delete_count to bound disk usage.
     * <p>
     * big_query_log_delete_count:
     * Hard cap on the number of retained rolled fe.big_query.log files, enforced by the Delete action.
     * <= 0 disables the cap.
     */
    @ConfField
    public static String big_query_log_dir = Config.STARROCKS_HOME_DIR + "/log";
    @ConfField
    public static int big_query_log_roll_num = 10;
    @ConfField
    public static String[] big_query_log_modules = {"query"};
    @ConfField
    public static String big_query_log_roll_interval = "DAY";
    @ConfField
    public static String big_query_log_delete_age = "7d";
    @ConfField
    public static String big_query_log_roll_file_index = "min";
    @ConfField
    public static int big_query_log_delete_count = -1;

    /**
     * profile_log_dir:
     * This specifies FE profile log dir.
     * <p>
     * profile_log_roll_num:
     * Maximal FE log files to be kept within a profile_log_roll_interval.
     * <p>
     * profile_log_roll_interval:
     * DAY:  log suffix is yyyyMMdd
     * HOUR: log suffix is yyyyMMddHH
     * <p>
     * profile_log_delete_age:
     * default is 7 days, if log's last modify time is 7 days ago, it will be deleted.
     * support format:
     * 7d      7 days
     * 10h     10 hours
     * 60m     60 minutes
     * 120s    120 seconds
     * <p>
     * profile_log_roll_file_index:
     * Rollover file index strategy for fe.profile.log: min, max, or nomax.
     * Default 'min'. With 'nomax' set profile_log_delete_count to bound disk usage.
     * <p>
     * profile_log_delete_count:
     * Hard cap on the number of retained rolled fe.profile.log files, enforced by the Delete action.
     * <= 0 disables the cap.
     */
    @ConfField(mutable = true, comment = "Whether to enable writing query profiles to fe.profile.log.")
    public static boolean enable_profile_log = true;

    @ConfField(mutable = true, comment = "Minimum query latency (ms) to log a profile to fe.profile.log. " +
            "Only queries with latency >= this value are logged. 0 means log all profiles (no threshold).")
    public static long profile_log_latency_threshold_ms = 0;

    @ConfField
    public static String profile_log_dir = Config.STARROCKS_HOME_DIR + "/log";
    @ConfField
    public static int profile_log_roll_num = 5;
    @ConfField
    public static String profile_log_roll_interval = "DAY";
    @ConfField
    public static String profile_log_delete_age = "1d";
    @ConfField
    public static String profile_log_roll_file_index = "min";
    @ConfField
    public static int profile_log_delete_count = -1;
    @ConfField
    public static int profile_log_roll_size_mb = 1024; // 1 GB in MB

    @ConfField(mutable = true, comment = "Enable automatic log cleaning based on disk usage. " +
            "When enabled, logs will be cleaned when disk usage exceeds the threshold.")
    public static boolean log_cleaner_disk_util_based_enable = false;

    @ConfField(mutable = true, comment = "Disk usage threshold (percentage) to trigger log cleaning. " +
            "When disk usage exceeds this threshold, log cleaning will start. Default is 80, meaning 80%.")
    public static int log_cleaner_disk_usage_threshold = 80;

    @ConfField(mutable = true, comment = "Target disk usage (percentage) after log cleaning. " +
            "Log cleaning will continue until disk usage drops below this threshold. Default is 60, meaning 60%.")
    public static int log_cleaner_disk_usage_target = 60;

    @ConfField(mutable = true, comment = "Minimum retention days for audit log files. " +
            "Audit log files newer than this will not be deleted even if disk usage is high. Default is 3 days.")
    public static int log_cleaner_audit_log_min_retention_days = 3;

    @ConfField(mutable = true, comment = "Interval in seconds to check disk usage and clean logs. " +
            "Default is 300 seconds (5 minutes).")
    public static int log_cleaner_check_interval_second = 300;

    /**
     * @deprecated Use {@code log_plan_on_query_failure} instead.
     * Previously controlled whether the COSTS plan was written inline to fe.log on RpcException/BE crash.
     * Plan logging is now unified under log_plan_on_query_failure and written to fe.plan.log.
     */
    @ConfField(mutable = true)
    @Deprecated
    public static boolean log_plan_cancelled_by_crash_be = true;

    /**
     * When enabled, the COSTS plan of failed queries will be written to fe.plan.log.
     * Which failure types are logged is controlled by {@code plan_log_failure_types}.
     */
    @ConfField(mutable = true)
    public static boolean log_plan_on_query_failure = false;

    /**
     * When enabled, a full query dump (JSON with table metadata, statistics, plan, etc.)
     * of failed queries will be written to fe.dump.log for offline replay and diagnosis.
     * Which failure types trigger the dump is controlled by {@code plan_log_failure_types}.
     * Note: enabling this causes DumpInfo to be collected for every query, which adds overhead.
     * Default is false. Enable only when diagnosing persistent query failures.
     */
    @ConfField(mutable = true)
    public static boolean dump_query_on_failure = false;

    /**
     * Comma-separated list of query failure types that trigger plan logging to fe.plan.log.
     * Only effective when {@code log_plan_on_query_failure} is true.
     * Valid values (from QueryState.ErrType):
     *   ANALYSIS_ERR  - SQL analysis / semantic errors (usually user mistakes, low diagnostic value)
     *   BLACKLISTED   - query rejected by SQL blacklist
     *   IGNORE_ERR    - silently ignored errors (e.g. KILL statement)
     *   INTERNAL_ERR  - internal errors, BE crashes, RPC failures
     *   IO_ERR        - client connection lost
     *   EXEC_TIME_OUT - query execution timeout
     *   UNKNOWN       - unclassified errors
     * Default logs only execution-side failures that are worth investigating.
     */
    @ConfField(mutable = true)
    public static String[] plan_log_failure_types = {"INTERNAL_ERR", "UNKNOWN"};

    /**
     * Error message keywords that trigger plan/dump logging regardless of {@code plan_log_failure_types}.
     * When the error message of a failed query contains any of the listed substrings (case-insensitive),
     * the query plan is written to fe.plan.log and (if enabled) a dump is written to fe.dump.log.
     * This is useful for catching specific known-bad patterns (e.g. "OOM", "deadlock", "tablet not found")
     * without broadening the failure-type filter.
     * Empty by default (keyword matching disabled).
     * Example: plan_log_error_keywords = OOM, tablet not found, deadlock
     */
    @ConfField(mutable = true)
    public static String[] plan_log_error_keywords = {};

    /**
     * In high-concurrency scenarios, the logging of register and unregister query ID can become a bottleneck.
     * In such cases, it is possible to disable this switch.
     */
    @ConfField(mutable = true)
    public static boolean log_register_and_unregister_query_id = false;

    /**
     * Used to limit the maximum number of partitions that can be created when creating a dynamic partition table,
     * to avoid creating too many partitions at one time.
     */
    @ConfField(mutable = true)
    public static int max_dynamic_partition_num = 500;

    /**
     * plugin_dir:
     * plugin install directory
     */
    @ConfField
    public static String plugin_dir = System.getenv("STARROCKS_HOME") + "/plugins";

    @ConfField(mutable = true)
    public static boolean plugin_enable = true;

    @ConfField
    public static String ext_dir = System.getenv("STARROCKS_HOME") + "/lib";

    /**
     * Labels of finished or cancelled load jobs will be removed
     * 1. after *label_keep_max_second*
     * or
     * 2. jobs total num > *label_keep_max_num*
     * The removed labels can be reused.
     * Set a short time will lower the FE memory usage.
     * (Because all load jobs' info is kept in memory before being removed)
     */
    @ConfField(mutable = true)
    public static int label_keep_max_second = 3 * 24 * 3600; // 3 days

    /**
     * Whether the load job views (information_schema loads, load_tracking_logs, routine_load_jobs, stream_loads,
     * SHOW LOAD / STREAM LOAD / ROUTINE LOAD, their SHOW PROC nodes and /api/{db}/_load_info) show a job only to
     * callers with a privilege on its target tables or OPERATE, and its rejected rows and the fields leading to them
     * only to callers with SELECT on them. Setting it to false returns every view to its earlier checks, and exposes
     * the rejected rows and error-log URLs to the users those checks let through.
     */
    @ConfField(mutable = true)
    public static boolean enable_new_load_job_privilege_check = true;

    /**
     * for load job managed by LoadManager, such as Insert, Broker load and Spark load.
     */
    @ConfField(mutable = true)
    public static int label_keep_max_num = 1000;

    /**
     * StreamLoadTasks hold by StreamLoadMgr will be cleaned
     */
    @ConfField(mutable = true)
    public static int stream_load_task_keep_max_num = 1000;

    /**
     * StreamLoadTasks of finished or cancelled can be removed
     * 1. after *stream_load_task_keep_max_second*
     * or
     * 2. tasks total num > *stream_load_task_keep_max_num*
     */
    @ConfField(mutable = true)
    public static int stream_load_task_keep_max_second = 3 * 24 * 3600; // 3 days

    /**
     * Scheme used in the Stream Load FE->BE/CN 307 redirect Location header.
     * Default "http" preserves the current behavior. Set to "https" to redirect
     * clients to a TLS endpoint (e.g. a TLS-terminating sidecar/proxy in front of
     * the BE/CN HTTP server), enabling an encrypted Stream Load data hop without
     * requiring the BE/CN HTTP server itself to serve TLS.
     * Only affects the Stream Load redirect; the FE leader redirect is unaffected.
     */
    @ConfField(mutable = true)
    public static String stream_load_redirect_scheme = "http";

    /**
     * Port used in the Stream Load FE->BE/CN 307 redirect Location header.
     * 0 (default) means use the backend's real be_http_port (current behavior).
     * Set to a non-zero port to redirect clients to a sidecar/proxy port that
     * terminates TLS and forwards to the BE/CN HTTP port.
     */
    @ConfField(mutable = true)
    public static int stream_load_redirect_port = 0;

    /**
     * When {@code true}, the Stream Load redirect scheme is derived from the inbound request's
     * {@code X-Forwarded-Proto} header when present (set by a TLS-terminating proxy in front of
     * the FE), overriding {@code stream_load_redirect_scheme} on a per-request basis. This makes
     * the redirect scheme-preserving: a client that reached the FE over HTTPS (via the proxy) is
     * redirected to {@code https}, while a plaintext client keeps {@code http} — so both coexist
     * without a cluster-wide setting. When {@code false} (default) or when the header is absent,
     * {@code stream_load_redirect_scheme} is used as before (fully backward-compatible).
     * Only honored for values {@code http}/{@code https} (case-insensitive); any other value is ignored.
     */
    @ConfField(mutable = true)
    public static boolean stream_load_redirect_honor_forwarded_proto = false;

    /**
     * The interval of the load history syncer.
     */
    @ConfField(mutable = true)
    public static int loads_history_sync_interval_second = 60;

    /**
     * The default retention days of load history.
     */
    @ConfField(mutable = true)
    public static int loads_history_retained_days = 30;

    /**
     * Number of daily partitions to keep in the {@code _statistics_.rejected_records}
     * system table. Older partitions are auto-dropped by {@code partition_live_number}.
     * The TableKeeper daemon reconciles the table's property with this value on each tick.
     */
    @ConfField(mutable = true)
    public static int rejected_records_retained_days = 7;

    /**
     * Load label cleaner will run every *label_clean_interval_second* to clean the outdated jobs.
     */
    @ConfField(mutable = true)
    public static int label_clean_interval_second = 4 * 3600; // 4 hours

    /////////////////////////////////////////////////    Task   ///////////////////////////////////////////////////
    @ConfField(mutable = true, comment = "Interval of task background jobs")
    public static int task_check_interval_second = 60; // 1 minute

    @ConfField(mutable = true, comment = "task ttl")
    public static int task_ttl_second = 24 * 3600;         // 1 day

    @ConfField(mutable = true, comment = "Max consecutive fail count of a task after which the task will be paused")
    public static int max_task_consecutive_fail_count = 10;

    @ConfField(mutable = true, comment = "task run ttl")
    public static int task_runs_ttl_second = 7 * 24 * 3600;     // 7 day

    @ConfField(mutable = true, comment = "task run execute timeout, default 4 hours")
    public static int task_runs_timeout_second = 4 * 3600;     // 4 hour

    @ConfField(mutable = true, comment = "max number of task run history. ")
    public static int task_runs_max_history_number = 10000;

    @ConfField(mutable = true, comment = "Minimum schedule interval of a task")
    public static int task_min_schedule_interval_s = 10;

    @ConfField(mutable = true, comment = "Interval of TaskManager TaskRun dispatch scheduler in milliseconds")
    public static int task_runs_dispatch_interval_ms = 1000;

    @ConfField(mutable = true, comment = "Interval of TableKeeper daemon")
    public static int table_keeper_interval_second = 30;

    @ConfField(mutable = true, comment = "Whether enable the task history archive feature")
    public static boolean enable_task_history_archive = true;

    @ConfField(mutable = true)
    public static boolean enable_task_run_fe_evaluation = true;

    // whether mask credential info in `information_schema.tasks` and `information_schema.task_runs`,
    // and in the task run definitions archived to `_statistics_.task_run_history`
    // if task count is big, mask process can be time consuming
    @ConfField(mutable = true)
    public static boolean enable_task_info_mask_credential = true;

    /**
     * The max keep time of some kind of jobs.
     * like schema change job and rollup job.
     */
    @ConfField(mutable = true)
    public static int history_job_keep_max_second = 7 * 24 * 3600; // 7 days

    /**
     * The max number of finished or cancelled alter jobs kept per alter handler (schema change and
     * optimize jobs share one budget, rollup jobs have another). Beyond it, the jobs that finished
     * earliest are removed first, regardless of {@link #history_job_keep_max_second}. A job is kept
     * while a running transaction may still be bound to its history schema or, in shared-data mode,
     * while a cluster snapshot still needs it, so the count can temporarily exceed this limit.
     * A value <= 0 disables the limit.
     */
    @ConfField(mutable = true)
    public static int history_job_keep_max_num = 10000;

    /**
     * the transaction will be cleaned after transaction_clean_interval_second seconds if the transaction is visible or aborted
     * we should make this interval as short as possible and each clean cycle as soon as possible
     */
    @ConfField
    public static int transaction_clean_interval_second = 30;

    // Configurations for meta data durability
    /**
     * StarRocks metadata will be saved here.
     * The storage of this dir is highly recommended as to be:
     * 1. High write performance (SSD)
     * 2. Safe (RAID)
     */
    @ConfField
    public static String meta_dir = Config.STARROCKS_HOME_DIR + "/meta";

    /**
     * temp dir is used to save intermediate results of some process, such as backup and restore process.
     * file in this dir will be cleaned after these process is finished.
     */
    @ConfField
    public static String tmp_dir = Config.STARROCKS_HOME_DIR + "/temp_dir";

    /**
     * Edit log type.
     * BDB: write log to bdbje
     * LOCAL: deprecated.
     */
    @ConfField
    public static String edit_log_type = "BDB";

    /**
     * bdbje port
     */
    @ConfField
    public static int edit_log_port = 9010;

    /**
     * Leader FE will save image every *edit_log_roll_num* meta journals.
     */
    @ConfField(mutable = true)
    public static int edit_log_roll_num = 50000;

    /**
     * Leader FE will also roll the edit log once the total size of meta journals written since
     * the last roll exceeds this value, in bytes. This bounds the replay backlog between two
     * checkpoints by size even when individual journal entries are large (e.g. materialized
     * view refresh logs whose size is proportional to the number of base table partitions).
     * 0 (default) disables the size-based trigger; *edit_log_roll_num* always applies.
     */
    @ConfField(mutable = true)
    public static long edit_log_roll_bytes = 0;

    @ConfField(mutable = true)
    public static int edit_log_write_slow_log_threshold_ms = 2000;

    /**
     * hdfs_read_buffer_size_kb for reading hdfs
     */
    @ConfField(mutable = true)
    public static int hdfs_read_buffer_size_kb = 8192;

    /**
     * hdfs_write_buffer_size_kb for writing hdfs
     */
    @ConfField(mutable = true)
    public static int hdfs_write_buffer_size_kb = 1024;

    /**
     * expire seconds for unused file system manager
     */
    @ConfField(mutable = true, aliases = {"hdfs_file_sytem_expire_seconds"})
    public static int hdfs_file_system_expire_seconds = 300;

    /**
     * Non-master FE will stop offering service
     * if metadata delay gap exceeds *meta_delay_toleration_second*
     */
    @ConfField(mutable = true)
    public static int meta_delay_toleration_second = 300;    // 5 min

    /**
     * Whether a follower or an observer that has just started waits until it has replayed everything that the leader had
     * committed when it joined, before it opens its service ports. If it is false, the ports are opened as soon as the
     * metadata is within *meta_delay_toleration_second*, and the answers of this FE can miss data, without an error, until
     * it has caught up.
     * <p>
     * It is meant for an FE that does not open its ports although the leader is running. The HTTP and MySQL ports are
     * closed while the FE waits, so it can only be set in fe.conf, for the next start.
     */
    @ConfField
    public static boolean enable_wait_for_leader_journal_on_startup = true;

    /**
     * Interval, in milliseconds, at which a non-leader FE re-evaluates whether its metadata is still
     * fresh enough to serve reads (see *meta_delay_toleration_second*). Values outside [10, 5000] are
     * clamped, because a check that runs less often than every few seconds defeats its own purpose and
     * would also slow down leader activation, which stops this thread.
     * <p>
     * The evaluation runs on a thread of its own rather than at the end of every replay cycle, because
     * a single journal entry can keep the replayer busy for an unbounded time (an applier waiting on a
     * database lock, a create/drop covering a very large number of tablets). While that lasts, the
     * replayer cannot report that the metadata went stale, so the node would keep serving a frozen
     * snapshot instead of forwarding its queries to the leader.
     * <p>
     * Mutable: snapshotted once per evaluation and used only to pace the checker thread, so a runtime
     * change takes effect from the next check on.
     */
    @ConfField(mutable = true, comment = "Interval at which a Follower or Observer FE re-checks whether " +
            "its metadata is fresh enough to serve reads. Clamped to [10, 5000].")
    public static long meta_freshness_check_interval_ms = 1000L;

    /**
     * A journal entry that has been applying for longer than this many seconds is reported in the FE log
     * as a stuck replay, together with the stack of the replayer thread, so the blocking applier can be
     * identified without attaching a debugger. Set to 0 to disable the report.
     * <p>
     * Mutable: read once per check and only controls logging.
     */
    @ConfField(mutable = true, comment = "Report a journal entry that has been applying for longer than " +
            "this in fe.log, with the replayer stack. Set to 0 to disable.")
    public static long metadata_replay_stuck_warn_threshold_second = 30;

    /**
     * Leader FE sync policy of bdbje.
     * If you only deploy one Follower FE, set this to 'SYNC'. If you deploy more than 3 Follower FE,
     * you can set this and the following 'replica_sync_policy' to WRITE_NO_SYNC.
     * more info, see:
     * <a href="http://docs.oracle.com/cd/E17277_02/html/java/com/sleepycat/je/Durability.SyncPolicy.html">SyncPolicy</a>
     */
    @ConfField
    public static String master_sync_policy = "SYNC"; // SYNC, NO_SYNC, WRITE_NO_SYNC

    /**
     * Follower FE sync policy of bdbje.
     */
    @ConfField
    public static String replica_sync_policy = "SYNC"; // SYNC, NO_SYNC, WRITE_NO_SYNC

    /**
     * Replica ack policy of bdbje.
     * more info, see:
     * <a href="http://docs.oracle.com/cd/E17277_02/html/java/com/sleepycat/je/Durability.ReplicaAckPolicy.html">ReplicaAckPolicy</a>
     */
    @ConfField
    public static String replica_ack_policy = "SIMPLE_MAJORITY"; // ALL, NONE, SIMPLE_MAJORITY

    /**
     * The heartbeat timeout of bdbje between master and follower.
     * the default is 30 seconds, which is same as default value in bdbje.
     * If the network is experiencing transient problems, of some unexpected long java GC annoying you,
     * you can try to increase this value to decrease the chances of false timeouts
     */
    @ConfField
    public static int bdbje_heartbeat_timeout_second = 30;

    /**
     * The timeout for bdbje replica ack
     */
    @ConfField
    public static int bdbje_replica_ack_timeout_second = 10;

    /**
     * The lock timeout of bdbje operation
     * If there are many LockTimeoutException in FE WARN log, you can try to increase this value
     */
    @ConfField
    public static int bdbje_lock_timeout_second = 1;

    /**
     * Set the maximum acceptable clock skew between non-leader FE to Leader FE host.
     * This value is checked whenever a non-leader FE establishes a connection to leader FE via BDBJE.
     * The connection is abandoned if the clock skew is larger than this value.
     */
    @ConfField
    public static long max_bdbje_clock_delta_ms = 5000; // 5s

    /**
     * bdb je log level
     * If you want to print all levels of logs, set to ALL
     */
    @ConfField
    public static String bdbje_log_level = "INFO";

    /**
     * bdb je cleaner thread number
     */
    @ConfField
    public static int bdbje_cleaner_threads = 1;

    /**
     * The cost of replaying the replication stream as compared to the cost of
     * performing a network restore, represented as a percentage.  Specifies
     * the relative cost of using a log file as the source of transactions to
     * replay on a replica as compared to using the file as part of a network
     * restore.  This parameter is used to determine whether a cleaned log file
     * that could be used to support replay should be removed because a network
     * restore would be more efficient.  The value is typically larger than
     * 100, to represent that replay is usually more expensive than network
     * restore for a given amount of log data due to the cost of replaying
     * transactions.  If the value is 0, then the parameter is disabled, and no
     * log files will be retained based on the relative costs of replay and
     * network restore.
     *
     * <p>Note that log files are always retained if they are known to be
     * needed to support replication for electable replicas that have been in
     * contact with the master within the REP_STREAM_TIMEOUT(default is 30min) period,
     * or by any replica currently performing replication. This parameter only
     * applies to the retention of additional files that might be useful to
     * secondary nodes that are out of contact, or to electable nodes that have
     * been out of contact for longer than REP_STREAM_TIMEOUT.</p>
     *
     * <p>To disable the retention of these additional files, set this
     * parameter to zero.</p>
     * <p>
     * If the bdb dir expands, set this param to 0.
     */
    @ConfField
    public static int bdbje_replay_cost_percent = 150;

    /**
     * For the version of 5.7, bdb-je will reserve unprotected files (which can be deleted safely) as much as possible,
     * this param (default is 0 in bdb-je, which means unlimited) controls the limit of reserved unprotected files.
     */
    @ConfField
    public static long bdbje_reserved_disk_size = 512L * 1024 * 1024;

    /**
     * The amount of free space (in bytes) bdb-je tries to keep on the volume holding `meta_dir`.
     * The same value gates FE startup: the FE refuses to start when the free space is below it.
     * <p>
     * The default equals the bdb-je default. Lowering it is the recovery path for an FE that cannot
     * start on a nearly full metadata volume: it lets bdb-je open and reclaim its own reserved files.
     * Note that bdb-je needs this headroom for its housekeeping, so a value far below the default
     * leaves an FE that starts but may reject metadata writes. Takes effect after a restart.
     */
    @ConfField
    public static long bdbje_free_disk_size = 5L * 1024 * 1024 * 1024;

    /**
     * Timeout seconds for doing checkpoint
     */
    @ConfField(mutable = true)
    public static long checkpoint_timeout_seconds = 24 * 3600;

    /**
     * True to only do checkpoint on leader node.
     * False to do checkpoint on the node with low memory usage.
     */
    @ConfField(mutable = true)
    public static boolean checkpoint_only_on_leader = false;

    /**
     * An FE does not run the GlobalStateMgr checkpoint and the StarMgr checkpoint at the same time. A checkpoint
     * that finds the FE busy with the other kind waits for it, and while it waits the leader starts no new
     * checkpoint of the other kind. This is the longest time, in seconds, that a checkpoint waits. After that the
     * leader sends it as it did before this limit existed, and an FE runs it together with the other kind.
     * 0 or less turns the limit off. Whatever this value, a checkpoint stops waiting once the journals since the
     * last image have doubled while it waited and are at least twice *edit_log_roll_num*, or twice
     * *edit_log_roll_bytes* in size.
     */
    @ConfField(mutable = true)
    public static long checkpoint_busy_wait_timeout_seconds = 3600;

    /**
     * While an FE downloads a metadata image from another FE, it syncs the image file to disk each time this
     * many MB have been written, instead of only once when the download is complete. A single sync of a whole
     * image keeps the meta disk busy for as long as writing the image takes, and the BDB journal writes on the
     * same disk wait behind it.
     * 0 or a negative value: sync only once, when the download is complete.
     * A change takes effect from the next download.
     */
    @ConfField(mutable = true)
    public static int image_download_sync_interval_mb = 100;

    /**
     * The maximum speed, in MB per second, at which an FE downloads a metadata image from another FE.
     * It does not apply to the image that an FE downloads from its helper node at startup, for example when a
     * new FE joins the cluster.
     * 0 or a negative value: no limit.
     * A change takes effect from the next download.
     */
    @ConfField(mutable = true)
    public static int image_download_speed_limit_mb_per_second = 300;

    /**
     * the max txn number which bdbje can roll back when trying to rejoin the group
     */
    @ConfField
    public static int txn_rollback_limit = 100;

    /**
     * num of thread to handle heartbeat events in heartbeat_mgr.
     */
    @ConfField
    public static int heartbeat_mgr_threads_num = 8;

    /**
     * blocking queue size to store heartbeat task in heartbeat_mgr.
     */
    @ConfField
    public static int heartbeat_mgr_blocking_queue_size = 1024;

    @ConfField(comment = "[DEPRECATED] Number of thread to handle profile processing")
    @Deprecated
    public static int profile_process_threads_num = 2;

    @ConfField(comment = "[DEPRECATED] Size of blocking queue to store profile process task")
    @Deprecated
    public static int profile_process_blocking_queue_size = profile_process_threads_num * 128;

    /**
     * max num of thread to handle agent task in agent task thread-pool.
     */
    @ConfField
    public static int max_agent_task_threads_num = 4096;

    /**
     * This config will decide whether to resend agent task when create_time for agent_task is set,
     * only when current_time - create_time > agent_task_resend_wait_time_ms can ReportHandler do resend agent task
     */
    @ConfField(mutable = true)
    public static long agent_task_resend_wait_time_ms = 5000;

    /**
     * If true, FE will reset bdbje replication group(that is, to remove all electable nodes' info)
     * and is supposed to start as Leader. After reset, this node will be the only member in the cluster,
     * and the others node should be rejoin to this cluster by `Alter system add/drop follower/observer 'xxx'`;
     * Use this configuration only when the leader cannot be successfully elected
     * (Because most of the follower data has been damaged).
     */
    @ConfField
    public static boolean bdbje_reset_election_group = false;

    /**
     * If the bdb data is corrupted, and you want to start the cluster only with image, set this param to true
     */
    @ConfField
    public static boolean start_with_incomplete_meta = false;

    @ConfField(mutable = true, comment = "Allow in-place leader demotion in shared-nothing clusters. "
            + "When disabled, ALTER SYSTEM TRANSFER LEADER is rejected and a leader FE exits on losing leadership.")
    public static volatile boolean enable_graceful_leader_transfer = true;

    /**
     * Timeout, in seconds, used during leader demotion to seal and stop the journal writer and to
     * wait for in-flight leader WAL applies to drain (see {@code GlobalStateMgr.sealJournalWriter}).
     * If the journal writer cannot be sealed within this time the demotion stage fails and the FE
     * process is terminated for a clean restart, rather than let a stale leader's write slip past the
     * WAL-apply fence.
     */
    @ConfField(mutable = true)
    public static int leader_demotion_drain_timeout_sec = 180;

    /**
     * Timeout, in seconds, for a follower activating as leader to wait for its metadata replay thread
     * to drain and stop before the node starts writing the journal as leader. If the replay thread does
     * not stop within this time (e.g. a replay applier pinned on a lock it cannot acquire), the FE
     * process is terminated for a clean restart, because activating as leader while the replayer is
     * still applying journal entries would double-apply and corrupt metadata. (Catching up to the
     * latest metadata happens separately in replayJournal and is not bounded by this timeout.)
     */
    @ConfField(mutable = true)
    public static int leader_activation_drain_timeout_sec = 180;

    /**
     * If true, non-leader FE will ignore the metadata delay gap between Leader FE and its self,
     * even if the metadata delay gap exceeds *meta_delay_toleration_second*.
     * Non-leader FE will still offer read service.
     * <p>
     * This is helpful when you try to stop the Leader FE for a relatively long time for some reason,
     * but still wish the non-leader FE can offer read service.
     * <p>
     * Scope: this only overrides the *delay* verdict, never a replay *failure*. If metadata replay
     * threw, the node has an incomplete and possibly inconsistent metadata image rather than a merely
     * old one, so canRead and isReady are both false regardless of this flag, and stay false until a
     * later replay cycle succeeds. Setting this to true cannot bring such a node back into service.
     */
    @ConfField(mutable = true)
    public static boolean ignore_meta_check = false;

    /**
     * Specified an IP for frontend, instead of the ip get by *InetAddress.getByName*.
     * This can be used when *InetAddress.getByName* get an unexpected IP address.
     * Default is "0.0.0.0", which means not set.
     * CAN NOT set this as a hostname, only IP.
     */
    @ConfField
    public static String frontend_address = "0.0.0.0";

    /**
     * Declare a selection strategy for those servers have many ips.
     * Note that there should at most one ip match this list.
     * this is a list in semicolon-delimited format, in CIDR notation, e.g. 10.10.10.0/24
     * If no ip match this rule, will choose one randomly.
     */
    @ConfField
    public static String priority_networks = "";

    @ConfField
    public static boolean net_use_ipv6_when_priority_networks_empty = false;

    /**
     * DNS cache TTL (Time-To-Live) in seconds for successful DNS lookups.
     * This sets the Java security property 'networkaddress.cache.ttl' which controls
     * how long the JVM caches successful DNS lookups.
     * The FE also keeps the last resolved IP of each node hostname (see DnsCache) and re-resolves it in the
     * background once it is older than this TTL; a failed re-resolution keeps the last resolved IP.
     * Default is 60 seconds. Set to -1 to cache forever, 0 to disable caching.
     * With -1, a node whose IP changes keeps being reached at its old IP until the FE restarts.
     * With 0, every use waits for DNS: a slow or unreachable DNS server delays loads and queries, and a load
     * that waits while holding a table lock also blocks other operations on that table, such as DDL and
     * compaction.
     * Note: This is a static configuration and requires FE restart to take effect.
     */
    @ConfField
    public static int dns_cache_ttl_seconds = 60;

    /**
     * Fe http port
     * Currently, all FEs' http port must be same.
     */
    @ConfField
    public static int http_port = 8030;

    @ConfField(comment = "Whether to require Basic Auth for external HTTP endpoints. " +
            "Always exempt: the FE bootstrap probe (/api/bootstrap), the OAuth2 callback, and FE meta sync. " +
            "The health probe (/api/health), /metrics, /api/idle_status and /api/v2/feature require a login " +
            "but no privilege; allow_anonymous_health_probe exempts /api/health. " +
            "Default false for backward compatibility. Immutable; requires an FE restart to change.")
    public static boolean enable_http_auth = false;

    @ConfField(mutable = true, comment = "Whether /api/health answers requests without credentials when " +
            "enable_http_auth is true. Set it to true when an orchestrator, such as the kubelet running " +
            "Kubernetes startup, liveness and readiness probes, calls /api/health without credentials. " +
            "No effect when enable_http_auth is false.")
    public static boolean allow_anonymous_health_probe = false;

    /**
     * Master switch for Bearer-token authentication on the non-MySQL channels: the HTTP endpoints
     * (SQL API, Stream Load, Web UI, /metrics), Arrow Flight SQL, and the load RPCs a BE forwards
     * with auth_type=bearer. The token is verified against the JWT and OAuth2 security integrations
     * in {@code authentication_chain}, routed by its issuer, exactly as a MySQL token login is.
     * When false those channels refuse any {@code Authorization: Bearer ...} and only Basic (and the
     * Arrow Flight session tokens) remain; MySQL protocol authentication is never gated by this.
     */
    @ConfField(mutable = true)
    public static boolean enable_rest_bearer_authentication = true;

    /**
     * Lets a security-integration user present a JWT as the password of a MySQL login (the
     * {@code mysql_clear_password} frame). When such a password has the shape of a JWT, the chain
     * first offers it as a Bearer token to the JWT and OAuth 2.0 integrations; only if none
     * accepts it is it tried as a password against the LDAP integrations. This is what lets a
     * MySQL client without the OpenID Connect plugin log in through a JWT integration that shares
     * {@code authentication_chain} with an LDAP one. MySQL only: HTTP and Arrow Flight carry a
     * token in a Bearer header, so their Basic passwords are never read as tokens. Off by default:
     * a password that happens to look like a token then costs one refused token verification
     * before the password path, and the password path is the only one the login's outcome is
     * counted under.
     */
    @ConfField(mutable = true)
    public static boolean authentication_chain_accept_jwt_as_password = false;

    /**
     * Fe https port
     * Currently, all FEs' https port must be the same.
     */
    @ConfField
    public static int https_port = 8443;

    /**
     *  https enable flag. false by default.
     *  If the value is false, http is supported. Otherwise, https is supported.
     */
    @ConfField(comment = "enable https flag. false by default. If true then http " +
            "and https are both enabled on different ports. Otherwise, only http is enabled.")
    public static boolean enable_https = false;

    /**
     *  Property to whitelist ssl cipher suites, comma separated list, with regex support.
     *  If both whitelist and blacklist are set, blacklist takes precedence.
     */
    @ConfField
    public static String ssl_cipher_whitelist = "";

    /**
     *  Property to blacklist ssl cipher suites, comma separated list, with regex support.
     *  If both whitelist and blacklist are set, blacklist takes precedence.
     */
    @ConfField
    public static String ssl_cipher_blacklist = "";

    /**
     * Configs for query queue v2.
     * The configs {@code query_queue_v2_xxx} are effective only when {@code enable_query_queue_v2} is true.
     * @see com.starrocks.qe.scheduler.slot.QueryQueueOptions
     */
    @ConfField
    public static boolean enable_query_queue_v2 = true;
    /**
     * Used to calculate the total number of slots the system has.
     * If it is non-positive, Query Queue V2 uses 4 as the effective level.
     * The effective level is interpreted as a level against the default level 4:
     * total_slots = workers * cores_per_worker * (effective_level / 4).
     */
    @ConfField(mutable = true)
    public static int query_queue_v2_concurrency_level = 4;

    @ConfField(mutable = true, comment = "Schedule strategy of pending queries: SWRR/SJF")
    public static String query_queue_v2_schedule_strategy = QueryQueueOptions.SchedulePolicy.createDefault().name();

    @ConfField(mutable = true, comment = "Slot estimator strategy of queue based queries: PBE/MBE/CBE")
    public static String query_queue_slots_estimator_strategy = SlotEstimatorFactory.EstimatorPolicy.createDefault().name();

    @ConfField(mutable = true, comment = "The max number of history allocated slots for a query queue")
    public static int max_query_queue_history_slots_number = 0;

    /**
     * Used by MBE to estimate query slots from memory cost.
     * If it is non-positive, Query Queue V2 uses average worker memory per core.
     */
    @ConfField(mutable = true)
    public static long query_queue_v2_mem_bytes_per_slot = 0;

    /**
     * Retained for compatibility with existing Query Queue V2 serialized/debug output.
     * It is not used by PBE, MBE, or CBE slot estimation.
     */
    @ConfField(mutable = true)
    public static int query_queue_v2_num_rows_per_slot = 4096;
    /**
     * Used by CBE to estimate the number of slots of a query based on the plan cpu costs.
     * It is equal to the plan cpu costs divided by the configuration value and is limited to between
     * [1, min(totalSlots, number_of_workers * max(1, pipeline_dop / 2))].
     * It will be set to `1` if it is non-positive.
     */
    @ConfField(mutable = true)
    public static long query_queue_v2_cpu_costs_per_slot = 1_000_000_000;

    /**
     * Number of worker threads for http server to deal with http requests which may do
     * some I/O operations. If set with a non-positive value, it will use netty's default
     * value <code>DEFAULT_EVENT_LOOP_THREADS</code> which is availableProcessors * 2. The
     * default value is 0 which is same as the previous behaviour.
     * See
     * <a href="https://github.com/netty/netty/blob/netty-4.1.16.Final/transport/src/main/java/io/netty/channel/MultithreadEventLoopGroup.java#L40">DEFAULT_EVENT_LOOP_THREADS</a>
     * for details.
     */
    @ConfField
    public static int http_worker_threads_num = 0;

    /**
     * The backlog_num for netty http server
     * When you enlarge this backlog_num, you should ensure its value larger than
     * the linux /proc/sys/net/core/somaxconn config
     */
    @ConfField
    public static int http_backlog_num = 1024;

    @ConfField
    public static int http_max_initial_line_length = 4096;

    @ConfField
    public static int http_max_header_size = 32768;

    @ConfField
    public static int http_max_chunk_size = 8192;

    // Because the new version of netty has a stricter headers validation,
    // so the validation is turned off here to be compatible with old users
    // https://github.com/netty/netty/pull/12760
    @ConfField
    public static boolean enable_http_validate_headers = false;

    /**
     * If a request takes longer than the configured time, a log will be generated to trace it.
     */
    @ConfField(mutable = true)
    public static int http_slow_request_threshold_ms = 5000;

    /**
     * When obtaining hardware information, some sensitive commands will be executed indirectly through
     * the oshi library, such as: getent passwd
     * If you have higher requirements for security, you can turn off the acquisition of this information
     */
    @ConfField(mutable = true)
    public static boolean http_web_page_display_hardware = true;

    /**
     * Whether to enable the detail metrics for http. It may be expensive
     * to get those metrics, and only enable it for debug in general.
     */
    @ConfField(mutable = true)
    public static boolean enable_http_detail_metrics = false;

    @ConfField(mutable = true, comment = "Whether to handle HTTP request asynchronously." +
            "If enabled, a HTTP request is received in netty workers, and then submitted to a separate " +
            "thread pool to handle the business logic to avoid blocking the HTTP server. If disabled, " +
            "the business logic is also handled in netty workers.")
    public static boolean enable_http_async_handler = true;

    @ConfField(mutable = true, aliases = {"max_http_sql_service_task_threads_num"},
            comment = "Size of the thread pool for asynchronously processing HTTP request.")
    public static int http_async_threads_num = 4096;

    /**
     * Cluster name will be shown as the title of web page
     */
    @ConfField
    public static String cluster_name = "StarRocks Cluster";

    /**
     * FE thrift server port
     */
    @ConfField
    public static int rpc_port = 9020;

    /**
     * The connection timeout and socket timeout config for thrift server
     * The value for thrift_client_timeout_ms is set to be larger than zero to prevent
     * some hang up problems in java.net.SocketInputStream.socketRead0
     */
    @ConfField
    public static int thrift_client_timeout_ms = 5000;

    /**
     * The backlog_num for thrift server
     * When you enlarge this backlog_num, you should ensure its value larger than
     * the linux /proc/sys/net/core/somaxconn config
     */
    @ConfField
    public static int thrift_backlog_num = 1024;

    /**
     * the timeout for thrift rpc call
     */
    @ConfField(mutable = true)
    public static int thrift_rpc_timeout_ms = 10000;

    /**
     * the retry times for thrift rpc call
     */
    @ConfField(mutable = true)
    public static int thrift_rpc_retry_times = 3;

    @ConfField
    public static boolean thrift_rpc_strict_mode = true;

    // thrift rpc max body limit size. -1 means unlimited
    @ConfField
    public static int thrift_rpc_max_body_size = -1;

    // May be necessary to modify the following BRPC configurations in high concurrency scenarios.

    // The size of BRPC connection pool. It will limit the concurrency of sending requests, because
    // each request must borrow a connection from the pool.
    @ConfField
    public static int brpc_connection_pool_size = 16;

    // BRPC idle wait time (ms)
    @ConfField
    public static int brpc_idle_wait_max_time = 10000;

    // BRPC connection pool retry wait time (ms).
    // When a connection pool exception occurs (e.g. SYN packet loss), the retry will wait
    // this amount of time before attempting to reconnect. Default is 10ms.
    @ConfField(mutable = true)
    public static int brpc_connection_pool_retry_wait_time_ms = 10;

    @ConfField(mutable = true)
    public static int brpc_send_plan_fragment_timeout_ms = 60000;

    @ConfField
    public static boolean brpc_reuse_addr = true;

    @ConfField
    public static int brpc_min_evictable_idle_time_ms = 120000;

    @ConfField
    public static boolean brpc_short_connection = false;

    @ConfField
    public static boolean brpc_inner_reuse_pool = true;

    /**
     * FE mysql server port
     */
    @ConfField
    public static int query_port = 9030;

    /**
     * The backlog_num for mysql nio server
     * When you enlarge this backlog_num, you should ensure its value larger than
     * the linux /proc/sys/net/core/somaxconn config
     */
    @ConfField
    public static int mysql_nio_backlog_num = 1024;

    /**
     * num of thread to handle io events in mysql.
     */
    @ConfField
    public static int mysql_service_io_threads_num = 4;

    /**
     * Enable TCP Keep-Alive for MySQL connections. Useful for long-idled connections behind load balancers.
     */
    @ConfField
    public static boolean mysql_service_nio_enable_keep_alive = true;

    @ConfField
    public static boolean mysql_service_kill_after_disconnect = true;

    /**
     * Offer the MySQL compressed protocol (zlib and zstd) in the handshake. Only clients that ask for it
     * (e.g. mysql --compression-algorithms=zstd, JDBC useCompression=true) get compressed traffic.
     * Applies to new connections.
     */
    @ConfField(mutable = true)
    public static boolean mysql_service_compression_enabled = true;

    /**
     * max num of thread to handle task in mysql.
     */
    @ConfField
    public static int max_mysql_service_task_threads_num = 4096;

    /**
     * Per-packet write timeout for MysqlChannel result delivery. Bounds how long the FE
     * worker can wait for a slow client's TCP recv buffer to drain; without this the
     * worker can sit in {@code Selector.select()} indefinitely and the query becomes
     * unkillable by {@code KILL QUERY}. Set to 0 for the legacy unbounded wait.
     */
    @ConfField(mutable = true)
    public static long mysql_send_packet_timeout_ms = 60_000L;

    /**
     * modifies the version string returned by following situations:
     * select version();
     * handshake packet version.
     * global variable version.
     */
    @ConfField(mutable = true)
    public static String mysql_server_version = "8.0.33";

    /**
     * If a backend is down for *max_backend_down_time_second*, a BACKEND_DOWN event will be triggered.
     * Do not set this if you know what you are doing.
     */
    @ConfField(mutable = true)
    public static int max_backend_down_time_second = 3600; // 1h

    /**
     * If set to true, the backend will be automatically dropped after finishing decommission.
     * If set to false, the backend will not be dropped and remaining in DECOMMISSION state.
     */
    @ConfField(mutable = true)
    public static boolean drop_backend_after_decommission = true;

    // Configurations for load, clone, create table, alter table etc. We will rarely change them
    /**
     * Maximal waiting time for creating a single replica.
     * e.g.
     * if you create a table with #m tablets and #n replicas for each tablet,
     * the create table request will run at most (m * n * tablet_create_timeout_second) before timeout.
     */
    @ConfField(mutable = true)
    public static int tablet_create_timeout_second = 10;

    /**
     * minimal intervals between two publish version action
     */
    @ConfField
    public static int publish_version_interval_ms = 10;

    @ConfField(mutable = true)
    public static boolean lake_enable_batch_publish_version = true;

    /**
     * Route lake ADD INDEX / DROP INDEX alters through the LakeTableAddIndexJob /
     * LakeTableDropIndexJob fast path (metadata-only, no shadow index). Set to
     * false to fall back to the regular LakeTableSchemaChangeJob path. Intended
     * as a safety valve; the fast path is the supported default.
     */
    @ConfField(mutable = true)
    public static boolean enable_lake_add_index_fast_path = true;

    @ConfField(mutable = true)
    public static int lake_batch_publish_max_version_num = 10;

    /**
     * @deprecated No effect. Every transaction that no longer waits for an earlier one starts a publish batch in
     * each round, and the batch is published whatever its size, up to {@code lake_batch_publish_max_version_num}. A
     * minimum above 1 was unsafe: a batch that could never grow to the minimum, for example the last loads of a
     * table that becomes idle or a chain blocked at a multi-table transaction, was dropped in every round with no
     * fallback, so its committed transactions never became visible and later loads on the same tables queued
     * behind them. Kept, and still mutable, only so that an existing fe.conf entry or ADMIN SET FRONTEND CONFIG
     * on it keeps working.
     */
    @ConfField(mutable = true)
    @Deprecated
    public static int lake_batch_publish_min_version_num = 1;

    @ConfField(mutable = true, comment = "Allow batching consecutive multi-table transactions into one publish. " +
            "Effective only when lake_enable_batch_publish_version is true. An FE older than 4.1.5 replays such " +
            "a batch incorrectly (it applies the visible log of the first table only). When upgrading from such " +
            "a version, keep this false on the upgraded FEs until all FEs are upgraded. When downgrading to such " +
            "a version, set it to false and wait until the transactions committed before the change are " +
            "visible before creating the metadata image.")
    public static boolean lake_enable_batch_publish_multi_table = true;

    @ConfField(mutable = true, comment = "Retry a lake publish batch that did not finish with only the transactions " +
            "of that attempt, so that every partition keeps the new version of the attempt. When false, a retry " +
            "batch is rebuilt as usual and may take in transactions committed since.")
    public static boolean lake_enable_batch_publish_retry_freeze = true;

    /**
     * Minimum interval, in milliseconds, before PublishVersionDaemon retries a partition whose last publish
     * attempt failed, in shared-data (lake) mode. It applies to both the single-transaction and the batch
     * publish path.
     * Only a partition that actually failed waits. A partition that publishes on its first attempt is never
     * delayed, and one that is merely waiting for an earlier version to become visible is not treated as a
     * failure. Set it to 0 to retry on every daemon tick, which is the behaviour from before the backoff
     * existed. A negative value is clamped to 0.
     */
    @ConfField(mutable = true)
    public static long lake_publish_version_retry_interval_ms = 1000;

    @ConfField(mutable = true)
    public static boolean lake_use_combined_txn_log = false;

    @ConfField(mutable = true, comment = "Shared-data only. When true, FE tells each BE " +
            "to elect a per-partition coordinator for combined_txn_log collection, " +
            "fixing silent txn log loss on incremental-only channels where sender 0 " +
            "is absent. Safe to leave at the default: the flag is carried on every " +
            "OpenRequest as an optional proto field, so BEs older than this fix " +
            "(which don't know about the field) simply ignore it and fall back to " +
            "the legacy 'sender 0 collects all' rule — BE is always upgraded before " +
            "FE, so by the time FE emits `true` the BEs are already guaranteed to " +
            "honor it. Flip to false only as a runtime kill-switch if the new path " +
            "is ever suspected of regressing.")
    public static boolean lake_enable_per_partition_coordinator_txn_log = true;

    /**
     * @deprecated No effect. Whether the tablets of a shared-data partition share one version-1 tablet
     * metadata object is decided by the table property {@code file_bundling} alone, and the rollup and
     * schema-change jobs always create per-tablet version-1 metadata. As a switch of its own this item was
     * unsafe: on a table without {@code file_bundling}, a rollup or schema-change job wrote the shared object
     * of its new index to the same name as the base index's and overwrote it. Kept, and still mutable, only
     * so that an existing fe.conf entry or ADMIN SET FRONTEND CONFIG on it keeps working.
     */
    @ConfField(mutable = true)
    @Deprecated
    public static boolean lake_enable_tablet_creation_optimization = false;

    @ConfField(mutable = true, comment = "Max retry times for failed create tablet tasks in shared-data mode. " +
            "Only explicitly failed tasks are retried (not timeouts). Set 0 to disable retry.")
    public static int lake_create_tablet_max_retries = 1;

    /**
     * The thrift server max worker threads
     */
    @ConfField(mutable = true)
    public static int thrift_server_max_worker_threads = 4096;

    /**
     * How many connections may wait for a worker while all thrift_server_max_worker_threads workers
     * are busy. This bounds what the queue can hold, not what it will serve: a connection arriving
     * once the queue is full is closed immediately rather than retried, and a queued connection that
     * waits past thrift_server_queue_timeout_ms is closed unserved when a worker reaches it. The two
     * cases are counted apart, by thrift_server_rejected_connections_total and
     * thrift_server_expired_connections_total.
     */
    @ConfField
    public static int thrift_server_queue_size = 4096;

    /**
     * How long a connection may wait in the thrift server pending queue before a worker picks it up.
     * A connection that has waited longer is closed unserved, on the assumption that its caller has
     * abandoned it and serving it only holds a worker away from work someone is still waiting for.
     * With the check armed the queue can only ever hold fresh work, so it drains in O(timeout) after
     * a spike however deep it grew.
     * <p>
     * Off by default, because that assumption does not hold for every caller and the server cannot
     * tell which it is serving. A queued connection carries no deadline the acceptor can read, and
     * the deadlines callers actually use span four orders of magnitude: plain FE-internal RPCs give
     * up after thrift_rpc_timeout_ms (10s), but a statement forwarded from a follower waits
     * getExecTimeout() + thrift_rpc_timeout_ms -- 310s for a query at the default query_timeout, and
     * about four hours for an INSERT at the default insert_timeout -- and BE stream-load and
     * txn-commit RPCs wait stream_load_thrift_rpc_timeout_ms (60s) or a quarter of a load's own
     * timeout_second, whichever is larger. query_timeout, insert_timeout and timeout_second are all
     * user-settable and unbounded, so no fixed value is safe for every cluster: any timeout short
     * enough to help recovery can cut off a forwarded statement whose client is still waiting, during
     * exactly the saturation this is meant to shorten. Serving work whose caller has gone is the
     * lesser evil, so the default keeps it.
     * <p>
     * Arm it per cluster, above the largest deadline that cluster's clients actually rely on -- start
     * from its query_timeout and insert_timeout rather than from this file. Mutable, so it can be
     * armed, retuned, or switched back off without a restart. Every drop is counted in
     * thrift_server_expired_connections_total, and thrift_server_queue_wait_ms shows what the queue
     * waits look like before anything is armed at all.
     */
    @ConfField(mutable = true)
    public static long thrift_server_queue_timeout_ms = 0;

    /**
     * Maximal wait seconds for straggler node in load
     * eg.
     * there are 3 replicas A, B, C
     * load is already quorum finished(A,B) at t1 and C is not finished
     * if (current_time - t1) > 300s, then StarRocks will treat C as a failure node
     * will call transaction manager to commit the transaction and tell transaction manager
     * that C is failed
     * <p>
     * This is also used when waiting for publish tasks
     * <p>
     * TODO this parameter is the default value for all job and the DBA could specify it for separate job
     */
    @ConfField(mutable = true)
    public static int load_straggler_wait_second = 300;

    /**
     * The load scheduler running interval.
     * A load job will transfer its state from PENDING to LOADING to FINISHED.
     * The load scheduler will transfer load job from PENDING to LOADING
     * while the txn callback will transfer load job from LOADING to FINISHED.
     * So a load job will cost at most one interval to finish when the concurrency has not reached the upper limit.
     */
    @ConfField
    public static int load_checker_interval_second = 5;

    @ConfField(mutable = true)
    public static long lock_checker_interval_second = 30;

    /**
     * Check of deadlock is time consuming. Open it only when tracking problems.
     */
    @ConfField(mutable = true)
    public static boolean lock_checker_enable_deadlock_check = false;

    /**
     * Default broker load timeout
     */
    @ConfField(mutable = true)
    public static int broker_load_default_timeout_second = 14400; // 4 hour

    /**
     * Default timeout of spark submit task and wait for yarn response
     */
    @ConfField
    public static long spark_load_submit_timeout_second = 300; // 5min

    /**
     * Maximal bytes that a single broker scanner will read.
     * Do not set this if you know what you are doing.
     */
    @ConfField(mutable = true)
    public static long min_bytes_per_broker_scanner = 67108864L; // 64MB

    /**
     * Default insert load timeout
     */
    @Deprecated
    @ConfField(mutable = true)
    public static int insert_load_default_timeout_second = 3600; // 1 hour

    /**
     * Default stream load and streaming mini load timeout
     */
    @ConfField(mutable = true)
    public static int stream_load_default_timeout_second = 600; // 600s

    /**
     * Max stream load and streaming mini load timeout
     */
    @ConfField(mutable = true)
    public static int max_stream_load_timeout_second = 259200; // 3days

    @ConfField(mutable = true, comment =
            "The capacity of the cache that stores the mapping from transaction label to coordinator node.")
    public static int transaction_stream_load_coordinator_cache_capacity = 4096;

    @ConfField(mutable = true, comment = "The time to keep the coordinator mapping in the cache before it's evicted.")
    public static int transaction_stream_load_coordinator_cache_expire_seconds = 900;

    /**
     * Max stream load load batch size
     */
    @ConfField(mutable = true)
    public static int max_stream_load_batch_size_mb = 100;

    /**
     * Stream load max txn num per BE, less than 0 means no limit
     */
    @ConfField(mutable = true)
    public static int stream_load_max_txn_num_per_be = -1;

    /**
     * Default prepared transaction timeout
     */
    @ConfField(mutable = true)
    public static int prepared_transaction_default_timeout_second = 86400; // 1day

    @ConfField(mutable = true)
    public static int finish_transaction_default_lock_timeout_ms = 1000; // 1000ms
    /**
     * Max load timeout applicable to all type of load except for stream load and lake compaction
     */
    @ConfField(mutable = true)
    public static int max_load_timeout_second = 259200; // 3days

    /**
     * Min stream load timeout applicable to all type of load
     */
    @ConfField(mutable = true)
    public static int min_load_timeout_second = 1; // 1s

    // Configurations for spark load
    /**
     * Default spark dpp version
     */
    @ConfField
    public static String spark_dpp_version = "main";
    /**
     * Default spark load timeout
     */
    @ConfField(mutable = true)
    public static int spark_load_default_timeout_second = 86400; // 1 day

    /**
     * Default spark home dir
     */
    @ConfField
    public static String spark_home_default_dir = Config.STARROCKS_HOME_DIR + "/lib/spark2x";

    /**
     * Default spark dependencies path
     */
    @ConfField
    public static String spark_resource_path = "";

    /**
     * The specified spark launcher log dir
     */
    @ConfField
    public static String spark_launcher_log_dir = sys_log_dir + "/spark_launcher_log";

    /**
     * Default yarn client path
     */
    @ConfField
    public static String yarn_client_path = Config.STARROCKS_HOME_DIR + "/lib/yarn-client/hadoop/bin/yarn";

    /**
     * Default yarn config file directory
     * Each time before running the yarn command, we need to check that the
     * config file exists under this path, and if not, create them.
     */
    @ConfField
    public static String yarn_config_dir = Config.STARROCKS_HOME_DIR + "/lib/yarn-config";

    /**
     * Default number of waiting jobs for routine load and version 2 of load
     * This is a desired number.
     * In some situation, such as switch the master, the current number is maybe more than desired_max_waiting_jobs
     */
    @ConfField(mutable = true)
    public static int desired_max_waiting_jobs = 1024;

    /**
     * maximum concurrent running txn num including prepare, commit txns under a single db
     * txn manager will reject coming txns
     */
    @ConfField(mutable = true)
    public static int max_running_txn_num_per_db = 1000;

    /**
     * How far ahead, in milliseconds, the gtid generator reserves a batch when the next gtid would
     * pass the current batch end. Must be {@code >= 1}; values below 1 are treated as 1. Must also
     * fit in the remaining 42-bit snowflake timestamp ({@code GtidGenerator.MAX_TIMESTAMP}); a
     * larger value fails {@code nextGtid} rather than wrapping the batch end. A larger valid window
     * writes journal less often. The side effect is that unused reservation is discarded on
     * leader failover, so the timestamp field can jump forward by up to this window.
     */
    @ConfField(mutable = true)
    public static long gtid_batch_window_ms = 5000;

    @ConfField(mutable = true, comment = "A comma-separated list of transaction latency metric groups to report. " +
            "Load job source types (see TransactionState.LoadJobSourceType) are categorized into logical groups " +
            "for monitoring. When a group is enabled, its name is added as a 'type' label to transaction metrics. " +
            "Common groups include 'stream_load', 'routine_load', 'broker_load', 'insert', and 'compaction' " +
            "(for shared-data clusters). e.g. \"stream_load,routine_load\"")
    public static String txn_latency_metric_report_groups = "";

    /**
     * The load task executor pool size. This pool size limits the max running load tasks.
     * Currently, it only limits the load task of broker load, pending and loading phases.
     * It should be less than 'max_running_txn_num_per_db'
     */
    @ConfField(mutable = true, aliases = {"async_load_task_pool_size"})
    public static int max_broker_load_job_concurrency = 5;

    /**
     * Push down target table column types to files() in `insert from files()`.
     * Only rewrites types of columns that already exist in the inferred files schema.
     * For full schema push-down (column names + types), use the insert property "enable_push_down_schema".
     */
    @ConfField(mutable = true, aliases = {"files_enable_insert_push_down_schema"})
    public static boolean files_enable_insert_push_down_column_type = true;

    /**
     * Same meaning as *tablet_create_timeout_second*, but used when delete a tablet.
     */
    @ConfField(mutable = true)
    public static int tablet_delete_timeout_second = 2;
    /**
     * The high water of disk capacity used percent.
     * This is used for calculating load score of a backend.
     */
    @ConfField(mutable = true)
    public static double capacity_used_percent_high_water = 0.75;
    /**
     * Maximal timeout of ALTER TABLE request. Set long enough to fit your table data size.
     */
    @ConfField(mutable = true)
    public static int alter_table_timeout_second = 86400; // 1day

    /**
     * On an aggregate table, ALTER TABLE ... ADD COLUMN with neither an aggregate function nor the
     * KEY keyword is ambiguous, and treating it as a key column changes the table's aggregation key
     * and rewrites existing data. When false, such a statement is rejected and the error names both
     * options. When true, the column becomes a key column, which is the behavior before this was
     * introduced. Mutable, but not persisted across a restart unless set WITH PERSISTENT.
     */
    @ConfField(mutable = true)
    public static boolean allow_implicit_key_column_in_agg_add_column = false;

    /**
     * The alter handler max worker threads
     */
    @ConfField
    public static int alter_max_worker_threads = 4;

    /**
     * The alter handler max queue size for worker threads
     */
    @ConfField
    public static int alter_max_worker_queue_size = 4096;

    /**
     * Online optimize table allows to optimize a table without blocking write operations.
     */
    @ConfField(mutable = true)
    public static boolean enable_online_optimize_table = false;

    /**
     * If set to true, FE will check backend available capacity by storage medium when create table
     * <p>
     * The default value should better set to true because if user
     * has a deployment with only SSD or HDD medium storage paths,
     * create an incompatible table with cause balance problem(SSD tablet cannot move to HDD path, vice versa).
     * But currently for compatible reason, we keep it to false.
     */
    @ConfField(mutable = true)
    public static boolean enable_strict_storage_medium_check = false;

    /**
     * After dropping database(table/partition), you can recover it by using RECOVER stmt.
     * And this specifies the maximal data retention time. After time, the data will be deleted permanently.
     */
    @ConfField(mutable = true)
    public static long catalog_trash_expire_second = 86400L; // 1day

    /**
     * The retention time for partition dropped by insert overwrite/mv rewrite/partition ttl etc.
     */
    @ConfField(mutable = true)
    public static long partition_recycle_retention_period_secs = 30 * 60L; // 30mins

    /**
     * Erase meta at least after this many milliseconds to avoid erase log ahead of drop log.
     */
    @ConfField(mutable = true)
    public static long catalog_recycle_bin_erase_min_latency_ms = 10L * 60L * 1000L; // 10 min

    /**
     * Maximum number of erase operations per cycle for actually deleting database/table/partition.
     * The erase operation will be locked, so one batch should not be too large.
     */
    @ConfField(mutable = true)
    public static int catalog_recycle_bin_erase_max_operations_per_cycle = 500;

    /**
     * Retry interval in milliseconds when an erase operation fails.
     */
    @ConfField(mutable = true)
    public static long catalog_recycle_bin_erase_fail_retry_interval_ms = 60L * 1000L; // 1 min

    /**
     * Parallel load fragment instance num in single host
     */
    @ConfField(mutable = true)
    public static int load_parallel_instance_num = 1;

    /**
     * Export checker's running interval.
     */
    @ConfField
    public static int export_checker_interval_second = 5;
    /**
     * Limitation of the concurrency of running export jobs.
     * Default is 5.
     * 0 is unlimited
     */
    @ConfField(mutable = true)
    public static int export_running_job_num_limit = 5;
    /**
     * Limitation of the pending TaskRun queue length.
     * Default is 500.
     */
    @ConfField(mutable = true)
    public static int task_runs_queue_length = 500;
    /**
     * Limitation of the running TaskRun.
     * Default is 4.
     */
    @ConfField(mutable = true)
    public static int task_runs_concurrency = 4;

    /**
     * max num of thread to handle task runs in task runs executor thread-pool.
     */
    @ConfField
    public static int max_task_runs_threads_num = 512;

    /**
     * Default timeout of export jobs.
     */
    @ConfField(mutable = true)
    public static int export_task_default_timeout_second = 2 * 3600; // 2h
    /**
     * Max bytes of data exported by each export task on each BE.
     * Used to split the export job for parallel processing.
     * Calculated according to the size of compressed data, default is 256M.
     */
    @ConfField(mutable = true)
    public static long export_max_bytes_per_be_per_task = 268435456; // 256M
    /**
     * Size of export task thread pool, default is 5.
     */
    @ConfField
    public static int export_task_pool_size = 5;

    // Configurations for consistency check
    /**
     * Consistency checker will run from *consistency_check_start_time* to *consistency_check_end_time*.
     * Default is from 23:00 to 04:00
     */
    @ConfField
    public static String consistency_check_start_time = "23";
    @ConfField
    public static String consistency_check_end_time = "4";
    /**
     * Default timeout of a single consistency check task. Set long enough to fit your tablet size.
     */
    @ConfField(mutable = true)
    public static long check_consistency_default_timeout_second = 600; // 10 min
    @ConfField(mutable = true)
    public static long consistency_tablet_meta_check_interval_ms = 2 * 3600 * 1000L; // every 2 hours
    /**
     * tablet can be checked only one time on one day, to avoid too many disk io in be
     */
    @ConfField(mutable = true)
    public static long consistency_check_cooldown_time_second = 24 * 3600L; // every 1 day

    // Configurations for query engine
    /**
     * Maximal number of connections per FE.
     */
    @ConfField
    public static int qe_max_connection = 4096;

    /**
     * Used to limit element num of InPredicate in delete statement.
     */
    @ConfField(mutable = true)
    public static int max_allowed_in_element_num_of_delete = 10000;

    /**
     * When true, DELETE on a non-Primary-Key OLAP table (Duplicate / Aggregate / Unique Key)
     * returns an OK-packet info message reminding the user that DELETE writes delete markers
     * (merge-on-read) and recommending ALTER TABLE ... TRUNCATE PARTITION for bulk removal.
     */
    @ConfField(mutable = true)
    public static boolean enable_non_primary_key_delete_warning = true;

    /**
     * control materialized view
     */
    @ConfField(mutable = true)
    public static boolean enable_materialized_view = true;

    /**
     * control materialized view refresh order
     */
    @ConfField(mutable = true, comment = "Whether enable to refresh materialized view in ascending order or not, " +
            "false by default")
    public static boolean materialized_view_refresh_ascending = false;

    @ConfField(mutable = true, comment = "An internal optimization for external table refresh, " +
            "only refresh affected partitions of external table, instead of all of them ")
    public static boolean enable_materialized_view_external_table_precise_refresh = true;

    /**
     * Control whether to enable spill for all materialized views in the refresh mv.
     */
    @ConfField(mutable = true)
    public static boolean enable_materialized_view_spill = true;

    @ConfField(mutable = true, comment = "whether to collect metrics for materialized view by default")
    public static boolean enable_materialized_view_metrics_collect = true;

    @ConfField(mutable = true, comment = "whether to enable text based rewrite by default, if true it will " +
            "build ast tree in materialized view initialization")
    public static boolean enable_materialized_view_text_based_rewrite = true;

    /**
     * When the materialized view fails to start FE due to metadata problems,
     * you can try to open this configuration,
     * and he can ignore some metadata exceptions.
     */
    @ConfField(mutable = true)
    public static boolean ignore_materialized_view_error = false;

    @ConfField(mutable = true, comment = "Whether to ignore task run history replay error in querying information_schema" +
            ".task_runs")
    public static boolean ignore_task_run_history_replay_error = false;

    /**
     * whether backup materialized views in backing databases. If not, will skip backing materialized views.
     */
    @ConfField(mutable = true)
    public static boolean enable_backup_materialized_view = false;

    /**
     * Whether to display all task runs or only the newest task run in ShowMaterializedViews command to be
     * compatible with old version.
     */
    @ConfField(mutable = true)
    public static boolean enable_show_materialized_views_include_all_task_runs = true;

    /**
     * The smaller schedule time is, the higher frequency TaskManager schedule which means
     * materialized view need to schedule to refresh.
     * <p>
     * When schedule time is too frequent and consumes a bit slow, FE will generate too much task runs and
     * may cost a lot of FE's memory, so add a config to control the min schedule time to avoid it.
     * </p>
     */
    @ConfField(mutable = true)
    public static int materialized_view_min_refresh_interval = 60; // 1 min

    /**
     * To avoid too many related materialized view causing too much fe memory and decreasing performance, set N
     * to determine which strategy you choose:
     * N <0      : always use non lock optimization and no copy related materialized views which
     * may cause metadata concurrency problem but can reduce many lock conflict time and metadata memory-copy consume.
     * N = 0    : use non lock optimization only for a table that carries no related materialized view
     * N > 0    : use non lock optimization when related mvs's num <= N, otherwise don't use non lock optimization
     * <p>
     * This limit weighs the cost of snapshotting a table against the time the meta lock is held instead, and
     * both sides are CPU only as long as planning stays local. It is therefore not applied to a statement that
     * also reads a table in an external catalog: there the lock would be held across partition, statistics and
     * file-list round trips to a system the FE does not control, while protecting nothing on that side. See
     * AnalyzerUtils.CopyUnsafeTablesCollector#isCopySafe.
     */
    @ConfField(mutable = true)
    public static int skip_whole_phase_lock_mv_limit = 5;

    @ConfField
    public static boolean enable_udf = false;

    @ConfField(mutable = true)
    public static boolean enable_decimal_v3 = true;

    @ConfField(mutable = true)
    public static boolean enable_sql_blacklist = false;

    /**
     * If set to true, dynamic partition feature will open
     */
    @ConfField(mutable = true)
    public static boolean dynamic_partition_enable = true;

    /**
     * Decide how often to check dynamic partition
     */
    @ConfField(mutable = true)
    public static long dynamic_partition_check_interval_seconds = 600;

    /**
     * If set to true, memory tracker feature will open
     */
    @ConfField(mutable = true)
    public static boolean memory_tracker_enable = true;

    @ConfField(mutable = true, comment = "whether to collect metrics for warehouse")
    public static boolean enable_collect_warehouse_metrics = true;

    /**
     * Decide how often to track the memory usage of the FE process
     */
    @ConfField(mutable = true)
    public static long memory_tracker_interval_seconds = 60;

    /**
     * true to enable collect proc memory alloc profile
     */
    @ConfField(mutable = true, comment = "true to enable collect proc memory alloc profile")
    public static boolean proc_profile_mem_enable = true;

    /**
     * true to enable collect proc cpu profile
     */
    @ConfField(mutable = true, comment = "true to enable collect proc cpu profile")
    public static boolean proc_profile_cpu_enable = true;

    /**
     * The number of seconds it takes to collect single proc profile
     */
    @ConfField(mutable = true, comment = "The number of seconds it takes to collect single proc profile")
    public static long proc_profile_collect_time_s = 120;

    /**
     * The number of days to retain profile files
     */
    @ConfField(mutable = true, comment = "The number of days to retain profile files")
    public static int proc_profile_file_retained_days = 1;

    /**
     * The number of bytes to retain profile files
     */
    @ConfField(mutable = true, comment = "The number of bytes to retain profile files")
    public static long proc_profile_file_retained_size_bytes = 2L * 1024 * 1024 * 1024;

    /**
     * Maximum Java stack depth for proc profile collection
     */
    @ConfField(mutable = true, comment = "Maximum Java stack depth for proc profile collection, default is 128")
    public static int proc_profile_jstack_depth = 128;

    /**
     * If batch creation of partitions is allowed to create half of the partitions, it is easy to generate holes.
     * By default, this is not enabled. If it is turned on, the partitions built by batch creation syntax will
     * not allow partial creation.
     */
    @ConfField(mutable = true)
    public static boolean enable_create_partial_partition_in_batch = false;

    @ConfField(mutable = true, comment = "The interval of create partition batch, to avoid too frequent")
    public static long mv_create_partition_batch_interval_ms = 1000;

    @ConfField(mutable = true, comment = "Whether to prefer string type for fixed length char/varchar column " +
            "in materialized view creation")
    public static boolean transform_type_prefer_string_for_varchar = true;

    @ConfField(mutable = true, comment = "Whether materialized view rewrite should consider underlying table data layout " +
            "(e.g., colocation property, table sort keys) when deciding rewrite applicability: enable/disable/force"
    )
    public static String mv_rewrite_consider_data_layout_mode = "enable";

    @ConfField(mutable = true, comment = "Whether to enable automatic repairing of materialized views " +
            "that are broken due to base table schema changes")
    public static boolean enable_mv_automatic_repairing_for_broken_base_tables = true;

    /**
     * The number of query retries.
     * A query may retry if we encounter RPC exception and no result has been sent to user.
     * You may reduce this number to avoid Avalanche disaster.
     */
    @ConfField(mutable = true)
    public static int max_query_retry_time = 2;

    /**
     * In order not to wait too long for create table(index), set a max timeout.
     */
    @ConfField(mutable = true)
    public static int max_create_table_timeout_second = 600;

    @ConfField(mutable = true, comment = "The maximum number of replicas to create serially." +
            "If actual replica count exceeds this, replicas will be created concurrently.")
    public static int create_table_max_serial_replicas = 128;

    // Configurations for backup and restore
    /**
     * Plugins' path for BACKUP and RESTORE operations. Currently, deprecated.
     */
    @Deprecated
    @ConfField
    public static String backup_plugin_path = "/tools/trans_file_tool/trans_files.sh";

    // default timeout of backup job
    @ConfField(mutable = true)
    public static int backup_job_default_timeout_ms = 86400 * 1000; // 1 day

    /**
     * Whether expired backup snapshots are deleted from their repository automatically.
     */
    @ConfField(mutable = true)
    public static boolean enable_backup_snapshot_auto_clean = true;

    /**
     * How often expired backup snapshots are looked for.
     */
    @ConfField(mutable = true)
    public static long backup_clean_check_interval_seconds = 3600;

    /**
     * How many consecutive failures automatic cleanup makes on one snapshot before leaving it alone.
     * Only the cleaner's own failures are counted. The count is kept in memory, so a restart, a
     * leader switch, or raising this limit lets cleanup try again; DROP SNAPSHOT deletes the
     * snapshot regardless of it.
     */
    @ConfField(mutable = true)
    public static int backup_clean_retry_limit = 3;

    // Set runtime locale when exec some cmds
    @ConfField
    public static String locale = "zh_CN.UTF-8";

    /**
     * 'storage_usage_soft_limit_percent' limit the max capacity usage percent of a Backend storage path.
     * 'storage_usage_soft_limit_left_bytes' limit the minimum left capacity of a Backend storage path.
     * If both limitations are reached, this storage path can not be chosen as tablet balance destination.
     * But for tablet recovery, we may exceed these limit for keeping data integrity as much as possible.
     */
    @ConfField(mutable = true, aliases = {"storage_high_watermark_usage_percent"})
    public static int storage_usage_soft_limit_percent = 90;
    @ConfField(mutable = true, aliases = {"storage_min_left_capacity_bytes"})
    public static long storage_usage_soft_limit_reserve_bytes = 200L * 1024 * 1024 * 1024; // 200GB

    /**
     * If capacity of disk reach the 'storage_usage_hard_limit_percent' and 'storage_usage_hard_limit_reserve_bytes',
     * the following operation will be rejected:
     * 1. load job
     * 2. restore job
     */
    @ConfField(mutable = true, aliases = {"storage_flood_stage_usage_percent"})
    public static int storage_usage_hard_limit_percent = 95;
    @ConfField(mutable = true, aliases = {"storage_flood_stage_left_capacity_bytes"})
    public static long storage_usage_hard_limit_reserve_bytes = 100L * 1024L * 1024 * 1024; // 100GB

    /**
     * update interval of tablet stat
     * All frontends will get tablet stat from all backends at each interval
     */
    @ConfField(mutable = true)
    public static long tablet_stat_update_interval_second = 300;  // 5 min

    @ConfField(mutable = true, comment = "for testing statistics behavior")
    public static boolean enable_sync_tablet_stats = true;

    @ConfField(mutable = true, comment = "time interval to collect tablet info from backend")
    public static long tablet_collect_interval_seconds = 60;

    @ConfField(mutable = true, comment = "Timeout for calling BE get_tablets_info rpc")
    public static int tablet_collect_timeout_seconds = 60;

    /**
     * The tryLock timeout configuration of globalStateMgr lock.
     * Normally it does not need to change, unless you need to test something.
     */
    @ConfField(mutable = true)
    public static long catalog_try_lock_timeout_ms = 5000; // 5 sec

    /**
     * if this is set to true
     * all pending load job will fail when call begin txn api
     * all prepare load job will fail when call commit txn api
     * all committed load job will wait to be published
     */
    @ConfField(mutable = true)
    public static boolean disable_load_job = false;

    /**
     * One master daemon thread will update database used data quota for db txn manager
     * every db_used_data_quota_update_interval_secs
     */
    @ConfField(mutable = true, comment = "The interval to update the database used data quota in seconds")
    public static int db_used_data_quota_update_interval_secs = 300;

    /**
     * Load using hadoop cluster will be deprecated in the future.
     * Set to true to disable this kind of load.
     */
    @ConfField(mutable = true)
    public static boolean disable_hadoop_load = false;

    /**
     * the default slot number per path in tablet scheduler
     * TODO(cmy): remove this config and dynamically adjust it by clone task statistic
     */
    @ConfField(mutable = true, aliases = {"schedule_slot_num_per_path"})
    public static int tablet_sched_slot_num_per_path = 8;

    // if the number of scheduled tablets in TabletScheduler exceed max_scheduling_tablets
    // skip checking.
    @ConfField(mutable = true, aliases = {"max_scheduling_tablets"})
    public static int tablet_sched_max_scheduling_tablets = 10000;

    /**
     * if set to true, TabletScheduler will not do balance.
     */
    @ConfField(mutable = true, aliases = {"disable_balance"})
    public static boolean tablet_sched_disable_balance = false;

    /**
     * The following configuration can set to true to disable the automatic colocate tables' relocation and balance.
     * if *disable_colocate_balance* is set to true, ColocateTableBalancer will not balance colocate tables.
     */
    @ConfField(mutable = true, aliases = {"disable_colocate_balance"})
    public static boolean tablet_sched_disable_colocate_balance = false;

    /**
     * Colocate balance is a very time-consuming operation,
     * and our system should try to avoid triggering colocate balance.
     * In the some situation, customers will stop all machines when the cluster is not in use to save machine resources.
     * When the machine is started again, unnecessary colocate balance
     * will be triggered due to the inconsistent start time of the machines.
     * To avoid this situation, we introduced the tablet_sched_colocate_balance_after_system_stable_time_s parameter.
     * If the status(alive and decommissioned) of all backend can maintain consistency within
     * tablet_sched_colocate_balance_after_system_stable_time_s, then the colocate balance will be triggered.
     * Default value is 15min.
     */
    @ConfField(mutable = true)
    public static long tablet_sched_colocate_balance_wait_system_stable_time_s = 15 * 60;

    /**
     * When setting to true, disable the overall balance behavior for colocate groups which treats all the groups
     * in all databases as a whole and balances the replica distribution between all of them.
     * See `ColocateBalancer.relocateAndBalanceAllGroups` for more details.
     * Notice: set `tablet_sched_disable_colocate_balance` to true will disable all the colocate balance behavior,
     * including this behavior and the per-group balance behavior. This configuration is only to disable the overall
     * balance behavior.
     */
    @ConfField(mutable = true)
    public static boolean tablet_sched_disable_colocate_overall_balance = true;

    @ConfField(mutable = true)
    public static long[] tablet_sched_colocate_balance_high_prio_backends = {};

    @ConfField(mutable = true)
    public static boolean tablet_sched_always_force_decommission_replica = false;

    /**
     * For certain deployment, like k8s pods + pvc, the replica is not lost even the
     * corresponding backend is detected as dead, because the replica data is persisted
     * on a pvc which is backed by a remote storage service, such as AWS EBS. And later,
     * k8s control place will schedule a new pod and attach the pvc to it which will
     * restore the replica to a {@link Replica.ReplicaState#NORMAL} state immediately. But normally
     * the {@link com.starrocks.clone.TabletScheduler} of Starrocks will start to schedule
     * {@link LocalTablet.TabletHealthStatus#REPLICA_MISSING} tasks and create new replicas in a short time.
     * After new pod scheduling is completed, {@link com.starrocks.clone.TabletScheduler} has
     * to delete the redundant healthy replica which cause resource waste and may also affect
     * the loading process.
     *
     * <p>When a backend is considered to be dead, this configuration specifies how long the
     * {@link com.starrocks.clone.TabletScheduler} should wait before starting to schedule
     * {@link LocalTablet.TabletHealthStatus#REPLICA_MISSING} tasks. It is intended to leave some time for
     * the external scheduler like k8s to handle the repair process before internal scheduler kicks in
     * or for the system administrator to restart and put the backend online in time.
     * To be noticed, it only affects the dead backend situation, the scheduler
     * may still schedule {@link LocalTablet.TabletHealthStatus#REPLICA_MISSING} tasks because of
     * other reasons, like manually setting a replica as bad, actively decommission a backend etc.
     *
     * <p>Currently this configuration only works for non-colocate tables, for colocate tables,
     * refer to {@link Config#tablet_sched_colocate_be_down_tolerate_time_s}.
     *
     * <p>For more discussion on this issue, see
     * <a href="https://github.com/StarRocks/starrocks-kubernetes-operator/issues/49">issue49</a>
     */
    @ConfField(mutable = true)
    public static long tablet_sched_be_down_tolerate_time_s = 900; // 15 min

    /**
     * If BE is down beyond this time, tablets on that BE of colocate table will be migrated to other available BEs
     */
    @ConfField(mutable = true)
    public static long tablet_sched_colocate_be_down_tolerate_time_s = 12L * 3600L;

    /**
     * If the number of balancing tablets in TabletScheduler exceed max_balancing_tablets,
     * no more balance check
     */
    @ConfField(mutable = true, aliases = {"max_balancing_tablets"})
    public static int tablet_sched_max_balancing_tablets = 500;

    /**
     * When create a table(or partition), you can specify its storage medium(HDD or SSD).
     * If set to SSD, this specifies the default duration that tablets will stay on SSD.
     * After that, tablets will be moved to HDD automatically.
     * You can set storage cooldown time in CREATE TABLE stmt.
     */
    @ConfField(mutable = true, aliases = {"storage_cooldown_second"})
    public static long tablet_sched_storage_cooldown_second = -1L; // won't cool down by default

    /**
     * If the tablet in scheduler queue has not been scheduled for tablet_sched_max_not_being_scheduled_interval_ms,
     * its priority will upgrade.
     * default is 15min
     */
    @ConfField(mutable = true)
    public static long tablet_sched_max_not_being_scheduled_interval_ms = 15 * 60 * 1000;

    /**
     * upper limit of the difference in disk usage of all backends, exceeding this threshold will cause
     * disk balance
     */
    @ConfField(mutable = true, aliases = {"balance_load_score_threshold"})
    public static double tablet_sched_balance_load_score_threshold = 0.1; // 10%

    /**
     * if all backends disk usage is lower than this threshold, disk balance will never happen
     */
    @ConfField(mutable = true, aliases = {"balance_load_disk_safe_threshold"})
    public static double tablet_sched_balance_load_disk_safe_threshold = 0.5; // 50%

    /**
     * the factor of delay time before deciding to repair tablet.
     * if priority is VERY_HIGH, repair it immediately.
     * HIGH, delay tablet_repair_delay_factor_second * 1;
     * NORMAL: delay tablet_repair_delay_factor_second * 2;
     * LOW: delay tablet_repair_delay_factor_second * 3;
     */
    @ConfField(mutable = true, aliases = {"tablet_repair_delay_factor_second"})
    public static long tablet_sched_repair_delay_factor_second = 60;

    /**
     * min_clone_task_timeout_sec and max_clone_task_timeout_sec is to limit the
     * min and max timeout of a clone task.
     * Under normal circumstances, the timeout of a clone task is estimated by
     * the amount of data and the minimum transmission speed(5MB/s).
     * But in special cases, you may need to manually set these two configs
     * to ensure that the clone task will not fail due to timeout.
     */
    @ConfField(mutable = true, aliases = {"min_clone_task_timeout_sec"})
    public static long tablet_sched_min_clone_task_timeout_sec = 3 * 60L; // 3min
    @ConfField(mutable = true, aliases = {"max_clone_task_timeout_sec"})
    public static long tablet_sched_max_clone_task_timeout_sec = 2 * 60 * 60L; // 2h

    /**
     * tablet checker's check interval in seconds
     */
    @ConfField
    public static int tablet_sched_checker_interval_seconds = 20;

    @ConfField(mutable = true)
    public static int tablet_sched_max_migration_task_sent_once = 1000;

    @ConfField(mutable = true)
    public static long tablet_sched_consecutive_full_clone_delay_sec = 180; // 3min

    /**
     * Doing num based balance may break the disk size balance,
     * but the maximum gap between disks cannot exceed
     * tablet_sched_distribution_balance_threshold_ratio * tablet_sched_balance_load_score_threshold
     * If there are tablets in the cluster that are constantly balancing from A to B and B to A, reduce this value.
     * If you want the tablet distribution to be more balanced, increase this value.
     */
    @ConfField(mutable = true)
    public static double tablet_sched_num_based_balance_threshold_ratio = 0.5;

    /**
     * Persistent index rebuild is triggered only when the partition has new ingestion recently after clone finish.
     * currentTime - partition VisibleVersionTime < tablet_sched_pk_index_rebuild_threshold_seconds
     *
     * the default value is 2 days for T+1 ingestion.
     */
    @ConfField(mutable = true)
    public static int tablet_sched_pk_index_rebuild_threshold_seconds = 172800;

    @ConfField(mutable = true, comment = "How much time we should wait before dropping the tablet from BE on tablet report")
    public static long tablet_report_drop_tablet_delay_sec = 120;

    /**
     * After checked tablet_checker_partition_batch_num partitions, db lock will be released,
     * so that other threads can get the lock.
     * TODO: deprecate this configuration after ColocateTableBalancer.java module is optimized by lock holding time.
     */
    @ConfField(mutable = true)
    public static int tablet_checker_partition_batch_num = 500;

    /**
     * Default 1000ms provides a good balance between lock fairness and overhead.
     * Allows processing hundreds of partitions while preventing lock monopolization.
     */
    @ConfField(mutable = true, comment = "The maximum lock hold time per cycle for tablet checker before releasing " +
            "and reacquiring the table lock in milliseconds, default is 1000 (ms). " +
            "Values less than 100 will be treated as 100")
    public static int tablet_checker_lock_time_per_cycle_ms = 1000;

    @Deprecated
    @ConfField(mutable = true)
    public static int report_queue_size = 100;

    @ConfField(mutable = true, comment = "Whether to enable the collection of tablet numbers"
            + " for each disk in the 'SHOW PROC /BACKENDS/{id}' command")
    public static boolean enable_collect_tablet_num_in_show_proc_backend_disk_path = true;

    /**
     * If set to true, metric collector will be run as a daemon timer to collect metrics at fix interval
     */
    @ConfField
    public static boolean enable_metric_calculator = true;

    /**
     * Whether to export table-level metrics in FE.
     */
    @ConfField(mutable = true, comment = "Whether to export table-level metrics in FE")
    public static boolean enable_table_metrics_collect = true;

    /**
     * enable replicated storage as default table engine
     */
    @ConfField(mutable = true)
    public static boolean enable_replicated_storage_as_default_engine = true;

    /**
     * enable schedule insert query by row count
     */
    @ConfField(mutable = true)
    public static boolean enable_schedule_insert_query_by_row_count = true;

    /**
     * the max concurrent routine load task num of a single routine load job
     */
    @ConfField(mutable = true)
    public static int max_routine_load_task_concurrent_num = 5;

    /**
     * the max concurrent routine load task num per BE.
     * This is to limit the num of routine load tasks sending to a BE.
     */
    @ConfField(mutable = true)
    public static int max_routine_load_task_num_per_be = 16;

    /**
     * max load size for each routine load task
     */
    @ConfField(mutable = true)
    public static long max_routine_load_batch_size = 4294967296L; // 4GB

    /**
     * consume data time for each routine load task
     */
    @ConfField(mutable = true)
    public static long routine_load_task_consume_second = 15;

    /**
     * routine load task timeout
     * should bigger than 2 * routine_load_task_consume_second
     * but can not be less than 10s because when one be down the load time will be at least 10s
     */
    @ConfField(mutable = true)
    public static long routine_load_task_timeout_second = 60;

    /**
     * The execution mode of a new Kafka routine load job that does not set execution_mode. "coordinated" loads each
     * round of the job as one transaction planned and committed by FE and executed on several nodes; "classic" loads
     * each task on one BE. Changing it does not affect existing jobs.
     */
    @ConfField(mutable = true, comment = "The execution mode of a new Kafka routine load job that does not set " +
            "execution_mode: coordinated or classic")
    public static String routine_load_default_execution_mode = "classic";

    /**
     * The upper bound of the retry wait of a coordinated routine load job after consecutive failed rounds. The wait
     * doubles from 1s with each failure. While the failed rounds all ran out of time, the wait stays within the job's
     * max_consume_duration, or 1s if that is shorter. The next round starts after this wait or the job's load_interval,
     * whichever is longer.
     */
    @ConfField(mutable = true, comment = "The upper bound of the retry wait of a coordinated routine load job " +
            "after consecutive failed rounds")
    public static long routine_load_max_backoff_interval_second = 60;

    /**
     * kafka util request timeout
     */
    @ConfField(mutable = true)
    public static long routine_load_kafka_timeout_second = 12;

    /**
     * pulsar util request timeout
     */
    @ConfField(mutable = true)
    public static long routine_load_pulsar_timeout_second = 12;

    /**
     * it can't auto-resume routine load job as long as one of the backends is down
     */
    @ConfField(mutable = true)
    public static int max_tolerable_backend_down_num = 0;

    /**
     * a period for auto resume routine load
     */
    @ConfField(mutable = true)
    public static int period_of_auto_resume_min = 5;

    /**
     * The max number of files store in SmallFileMgr
     */
    @ConfField(mutable = true)
    public static int max_small_file_number = 100;

    /**
     * The max size of a single file store in SmallFileMgr
     */
    @ConfField(mutable = true)
    public static int max_small_file_size_bytes = 1024 * 1024; // 1MB

    /**
     * Save small files
     */
    @ConfField
    public static String small_file_dir = Config.STARROCKS_HOME_DIR + "/small_files";

    /**
     * control rollup job concurrent limit
     */
    @ConfField(mutable = true)
    public static int max_running_rollup_job_num_per_table = 1;

    /**
     * if set to false, auth check will be disabled, in case something goes wrong with the new privilege system.
     */
    @ConfField
    public static boolean enable_auth_check = true;

    @ConfField(comment = "How FE sets the password of the built-in root user while root has none. " +
            "empty: it does not. generate: it generates a random password and writes it to " +
            "<meta_dir>/initial_root_password on the FE that is the leader. hash: it uses the hash given by " +
            "initial_root_password_hash_file or initial_root_password_hash. " +
            "FE never replaces a password that is set. Set the same mode on all FEs.")
    public static String initial_root_password_mode = "empty";

    @ConfField(comment = "Path of the file that holds the initial password hash of root, in the format that " +
            "PASSWORD() returns. Used when initial_root_password_mode is hash.")
    public static String initial_root_password_hash_file = "";

    @ConfField(sensitive = true, comment = "The initial password hash of root, in the format that PASSWORD() " +
            "returns. Used when initial_root_password_mode is hash and initial_root_password_hash_file is not set.")
    public static String initial_root_password_hash = "";

    /**
     * If set to false, auth check for StarRocks external table will be disabled. The check
     * only happens on the target cluster.
     */
    @ConfField(mutable = true)
    public static boolean enable_starrocks_external_table_auth_check = true;

    /**
     * The authentication_chain configuration specifies the sequence of security integrations
     * that will be used to authenticate a user. Each security integration in the chain will be
     * tried in the order they are defined until one of them successfully authenticates the user.
     * The configuration should specify a list of names of the security integrations
     * that will be used in the chain.
     * <p>
     * For example, if user specifies the value with {"ldap", "native"}, SR will first try to authenticate
     * a user whose authentication info may exist in a ldap server, if failed, SR will continue trying to
     * authenticate the user to check whether it's a native user in SR,  i.e. it's created by SR and
     * its authentication info is stored in SR metadata.
     * <p>
     * For more information about security integration, you can refer to
     * {@link com.starrocks.authentication.SecurityIntegration}
     */
    @ConfField(mutable = true)
    public static String[] authentication_chain = {SecurityIntegration.AUTHENTICATION_CHAIN_MECHANISM_NATIVE};


    /**
     * JWKS cache lifetime in seconds. HTTP Bearer authenticates fully on every request, so the JWK
     * set is cached per JWKS URL instead of being fetched each time.
     */
    @ConfField(mutable = true)
    public static int jwks_cache_ttl_seconds = 600;

    /**
     * Refresh the cached JWKS this many seconds before it expires, in the background, to reduce
     * cache misses.
     */
    @ConfField(mutable = true)
    public static int jwks_cache_refresh_ahead_seconds = 300;

    /**
     * When the IdP is unreachable, keep serving the stale (expired) JWKS for at most this many
     * seconds.
     */
    @ConfField(mutable = true)
    public static int jwks_cache_outage_ttl_seconds = 3600;

    /**
     * Lower bound (seconds) on how often an unknown {@code kid} may trigger a forced JWKS refresh,
     * to guard against kid-flooding.
     */
    @ConfField(mutable = true)
    public static int jwks_cache_refresh_rate_limit_seconds = 30;

    /**
     * If set to true, the granularity of auth check extends to the column level
     */
    @ConfField(mutable = true)
    public static boolean authorization_enable_column_level_privilege = false;

    /**
     * ldap server host for authentication_ldap_simple
     */
    @ConfField(mutable = true)
    public static String authentication_ldap_simple_server_host = "";

    /**
     * ldap server port for authentication_ldap_simple
     */
    @ConfField(mutable = true)
    public static int authentication_ldap_simple_server_port = 389;

    @ConfField(mutable = true, comment = "TCP connect timeout in milliseconds for the LDAP bind done by " +
            "authentication_ldap_simple. Without it the bind falls back to the OS TCP timeout, which can pin " +
            "the request thread for minutes when the directory is unreachable. Matches the default of the other " +
            "LDAP paths (group provider, enterprise ldap integration).")
    public static int authentication_ldap_simple_conn_timeout_ms = 30000;

    @ConfField(mutable = true, comment = "Socket read timeout in milliseconds for the LDAP bind done by " +
            "authentication_ldap_simple.")
    public static int authentication_ldap_simple_conn_read_timeout_ms = 30000;

    @ConfField(mutable = true, comment = "How long (seconds) a rejected credential is remembered so that a " +
            "client retrying the same wrong password does not produce one LDAP bind per attempt. The cache key " +
            "includes a hash of the credential, so fixing the password takes effect immediately. 0 disables it.")
    public static int authentication_failure_cache_ttl_second = 10;

    @ConfField(mutable = true, comment = "Maximum number of rejected credentials remembered by " +
            "authentication_failure_cache_ttl_second. Bounds the memory a client (or an attacker) cycling " +
            "usernames can occupy.")
    public static int authentication_failure_cache_capacity = 1024;

    @ConfField(mutable = true, comment = "false to enable ssl connection")
    public static boolean authentication_ldap_simple_ssl_conn_allow_insecure = true;

    @ConfField(mutable = true, comment = "ldap ssl trust store file path, supports perm and jks formats")
    public static String authentication_ldap_simple_ssl_conn_trust_store_path = "";

    @ConfField(mutable = true, sensitive = true, comment = "LDAP SSL trust store file password; " +
            "no password is required for files in PEM format.")
    public static String authentication_ldap_simple_ssl_conn_trust_store_pwd = "";

    /**
     * users search base in ldap directory for authentication_ldap_simple
     */
    @ConfField(mutable = true)
    public static String authentication_ldap_simple_bind_base_dn = "";

    /**
     * the name of the attribute that specifies usernames in LDAP directory entries for authentication_ldap_simple
     */
    @ConfField(mutable = true)
    public static String authentication_ldap_simple_user_search_attr = "uid";

    /**
     * the root DN to search users for authentication_ldap_simple
     */
    @ConfField(mutable = true)
    public static String authentication_ldap_simple_bind_root_dn = "";

    /**
     * the root DN password to search users for authentication_ldap_simple
     */
    @ConfField(mutable = true, sensitive = true)
    public static String authentication_ldap_simple_bind_root_pwd = "";

    /**
     * The DN pattern for direct bind authentication for authentication_ldap_simple.
     * Use ${USER} as a placeholder for the username.
     * e.g. "uid=${USER},ou=People,dc=example,dc=com"
     * Multiple patterns can be separated by semicolon, e.g. "uid=${USER},ou=A,dc=com;uid=${USER},ou=B,dc=com"
     * When set, the system will skip the search step and directly bind with the constructed DN.
     */
    @ConfField(mutable = true, comment = "DN pattern for direct bind authentication; " +
            "use ${USER} as username placeholder, multiple patterns separated by semicolon")
    public static String authentication_ldap_simple_bind_dn_pattern = "";

    /**
     * Cluster-wide default for where the groups of an LDAP-authenticated user come from.
     * Legal values: "group_provider" (default, behavior unchanged), "memberof", "both".
     * A security integration property of the same name overrides this value.
     * This is a policy switch rather than a per-server setting, so a cluster-wide default is useful:
     * turning memberOf on everywhere is a single ADMIN SET FRONTEND CONFIG.
     */
    @ConfField(mutable = true, comment = "where the groups of an LDAP authenticated user come from: " +
            "group_provider (default) | memberof | both")
    public static String authentication_ldap_simple_group_source = "group_provider";

    /**
     * Name of the attribute on the user entry that carries its group membership.
     * "memberOf" fits Active Directory and OpenLDAP with the memberof overlay;
     * Sun/Oracle Directory Server and 389-DS use "isMemberOf".
     */
    @ConfField(mutable = true, comment = "name of the user entry attribute carrying group membership, " +
            "e.g. memberOf (AD, OpenLDAP with memberof overlay) or isMemberOf (389-DS)")
    public static String authentication_ldap_simple_memberof_attr = "memberOf";

    /**
     * Whether the StarRocks-side matching of an LDAP/AD user name is relaxed to ignore case.
     * <p>
     * When true, a login whose name differs only in case from a user created with
     * AUTHENTICATION_LDAP_SIMPLE still resolves to that user, so its per-user DN and the roles
     * granted to it apply; and a login authenticated by an LDAP security integration takes its
     * session identity from the name the directory holds rather than the one the client typed.
     * <p>
     * This both widens which stored user a login may resolve to and changes the value reported by
     * current_user() and SHOW PROCESSLIST, so it is opt-in. Native-password, JWT and OAuth2 users
     * are never affected. Group names are matched without regard to case independently of this.
     */
    @ConfField(mutable = true, comment = "Whether to relax LDAP/AD user name matching to be " +
            "case-insensitive on the StarRocks side. Affects native users whose auth plugin is " +
            "AUTHENTICATION_LDAP_SIMPLE and ephemeral users from an LDAP security integration. " +
            "Does not affect native-password, JWT or OAuth2 users.")
    public static boolean authentication_ldap_case_insensitive = false;

    /**
     * Whether a group name from a login matches a {@code GRANT ... TO EXTERNAL GROUP} entry or a
     * {@code permitted_groups} entry that differs from it only in case.
     * <p>
     * On by default because the first source of such groups was LDAP, whose {@code cn} is
     * case-insensitive in the directory: a GRANT written in another case than the directory
     * returns must not silently have no effect. An identity provider that distinguishes groups by
     * case (groups read from a JWT claim, for instance) wants this off, so that {@code Admins} and
     * {@code admins} stay two groups.
     * <p>
     * Only the comparison is affected. The names are stored and reported exactly as they arrived,
     * and handed to Apache Ranger unchanged, whatever this is set to.
     */
    @ConfField(mutable = true, comment = "Whether group names are matched ignoring case in " +
            "GRANT ... TO EXTERNAL GROUP and in the permitted_groups of a security integration. " +
            "Names are never rewritten; only the comparison changes.")
    public static boolean authentication_group_case_insensitive = true;

    /**
     * For forward compatibility, will be removed later.
     * check token when download image file.
     */
    @ConfField
    public static boolean enable_token_check = true;

    /**
     * Cluster token used for internal authentication.
     */
    @ConfField(sensitive = true)
    public static String auth_token = "";

    /**
     * When set to true, we cannot drop user named 'admin' or grant/revoke role to/from user named 'admin',
     * except that we're root user.
     */
    @ConfField(mutable = true)
    public static boolean authorization_enable_admin_user_protection = false;

    /**
     * When set to true, a cached query profile can be read only by the user who ran the query or by a holder of
     * SYSTEM OPERATE. This gates SHOW PROFILELIST, ANALYZE PROFILE, get_query_profile(), the /api/profile,
     * /api/query/progress and /api/query_detail endpoints (the last keeps listing every query but drops the
     * profile text and the plan rendered from it), and the /query and /query_profile web pages; the OPERATE
     * requirement that enable_http_auth already places on the endpoints is unchanged.
     * Off by default so an upgrade keeps the earlier behavior, in which every authenticated user can read every
     * profile; turn it on to restrict profile visibility.
     *
     * Turning it on has two visible consequences beyond the rule itself, both deliberate. /api/query/progress
     * stops accepting anonymous requests, because the rule needs a caller identity -- an existing anonymous
     * poller of it starts getting 401. And get_query_profile() requires SYSTEM OPERATE for an id whose profile
     * is not cached on the connected frontend, since the RPC that fetches it from the other frontends carries
     * no caller identity to authorize there; that narrows the cross-frontend lookup to OPERATE holders while
     * the check is on.
     *
     * Mutable so the check can be toggled without a restart. Changing it needs SYSTEM OPERATE, which already grants
     * full profile visibility, so the knob opens no path its holder lacks. Callers that apply it across several
     * rows snapshot it once so a flip mid-operation cannot produce a half-filtered result.
     */
    @ConfField(mutable = true)
    public static boolean authorization_enable_query_profile_access_check = false;

    /**
     * When set to true, guava cache is used to cache the privilege collection
     * for a specified user.
     */
    @ConfField(mutable = true)
    public static boolean authorization_enable_priv_collection_cache = true;

    /**
     * In some cases, some tablets may have all replicas damaged or lost.
     * At this time, the data has been lost, and the damaged tablets
     * will cause the entire query to fail, and the remaining healthy tablets cannot be queried.
     * In this case, you can set this configuration to true.
     * The system will replace damaged tablets with empty tablets to ensure that the query
     * can be executed. (but at this time the data has been lost, so the query results may be inaccurate)
     */
    @ConfField(mutable = true)
    public static boolean recover_with_empty_tablet = false;

    /**
     * Limit on the number of expr children of an expr tree.
     */
    @ConfField(mutable = true)
    public static int expr_children_limit = 10000;

    @ConfField(mutable = true)
    public static long max_planner_scalar_rewrite_num = 100000;

    @ConfField(mutable = true, comment = "The max depth that scalar operator optimization can be applied")
    public static int max_scalar_operator_optimize_depth = 256;

    @ConfField(mutable = true, comment = "scalar operator maximum number of flat children.")
    public static int max_scalar_operator_flat_children = 10000;

    @ConfField(mutable = true)
    public static int minmax_n_max_size = 10000;

    /**
     * statistic collect flag
     */
    @ConfField(mutable = true, comment = "Whether to enable periodic analyze job, " +
            "including auto analyze job and analyze jobs created by user")
    public static boolean enable_statistic_collect = true;

    @ConfField(mutable = true, comment = "enable auto collect internal statistics in the background")
    public static boolean enable_auto_collect_statistics = true;

    @ConfField(mutable = true, comment = "trigger task immediately after creating analyze job")
    public static boolean enable_trigger_analyze_job_immediate = true;

    /**
     * whether to automatically collect statistics on temporary tables
     */
    @ConfField(mutable = true)
    public static boolean enable_temporary_table_statistic_collect = true;

    /**
     * Controls automatic statistics collection and maintenance triggered by data loading operations.
     * This includes:
     * 1. Statistics collection when data is loaded into a partition for the first time (version == 2)
     * 2. Statistics collection for empty partitions during data loading
     * 3. Statistics copying/updating for INSERT OVERWRITE operations
     *
     * Decision Policy for Statistics Collection Type:
     * - For INSERT OVERWRITE:
     *   deltaRatio = |targetRows - sourceRows| / (sourceRows + 1)
     *   - If deltaRatio < statistic_sample_collect_ratio_threshold_of_first_load: No collection, copy existing stats
     *   - Else if targetRows > statistic_sample_collect_rows: Use SAMPLE statistics
     *   - Else: Use FULL statistics
     *
     * - For First Load by INSERT (physical partition commit version == 2):
     *   totalRows = sum of FE row counts of the candidate first-load logical partitions
     *   deltaRatio = loadRows / (totalRows + 1)
     *   - If deltaRatio < statistic_sample_collect_ratio_threshold_of_first_load: No collection
     *   - Else if loadRows > statistic_sample_collect_rows: Use SAMPLE statistics
     *   - Else: Use FULL statistics
     *
     * - For UPDATE (when enable_statistic_collect_on_update is enabled):
     *   totalRows = positive table row count from statistics metadata, otherwise affected partitions' FE row counts
     *   deltaRatio = loadRows / (totalRows + 1)
     *   - If deltaRatio < statistic_sample_collect_ratio_threshold_of_first_load: No collection
     *   - Else if loadRows > statistic_sample_collect_rows: Use SAMPLE statistics
     *   - Else: Use FULL statistics
     *
     * Synchronization Behavior:
     * - DML statements (INSERT/INSERT OVERWRITE): sync=true, useLock=true
     *   Waits for statistics collection to complete (up to semi_sync_collect_statistic_await_seconds)
     * - Incremental refresh of a materialized view that already has statistics: sync=false, useLock=true
     *   Statistics collection runs asynchronously without blocking the refresh
     * - Stream load and broker load: sync=false, useLock=false
     *   Statistics collection runs asynchronously without blocking the load
     *
     * Note: Disabling this will prevent all loading-triggered statistics operations, including
     * statistics maintenance for INSERT OVERWRITE, which may leave tables without statistics.
     */
    @ConfField(mutable = true)
    public static boolean enable_statistic_collect_on_first_load = true;

    @ConfField(mutable = true, comment = "Whether trigger statistic collection on update statement")
    public static boolean enable_statistic_collect_on_update = true;

    /**
     * Max await time for semi-sync statistics collection during data loading (DML operations).
     * This applies to INSERT and INSERT OVERWRITE statements where sync=true.
     * Stream load, broker load, and incremental refreshes of a materialized view that already has statistics use
     * async mode and are not affected by this setting.
     * If statistics collection exceeds this timeout, the load continues without waiting.
     */
    @ConfField(mutable = true)
    public static long semi_sync_collect_statistic_await_seconds = 30;

    /**
     * The start time of day when auto-updates are enabled
     */
    @ConfField(mutable = true)
    public static String statistic_auto_analyze_start_time = "00:00:00";

    /**
     * The end time of day when auto-updates are enabled
     */
    @ConfField(mutable = true)
    public static String statistic_auto_analyze_end_time = "23:59:59";

    /**
     * a period of create statistics table automatically by the StatisticsMetaManager
     */
    @ConfField(mutable = true)
    public static long statistic_manager_sleep_time_sec = 60; // 60s

    /**
     * The interval of TabletWriteLogHistorySyncer to sync tablet write log history.
     */
    @ConfField(mutable = true)
    public static long tablet_write_log_history_sync_interval_sec = 60;

    /**
     * Analyze status keep time in catalog
     */
    @ConfField(mutable = true)
    public static long statistic_analyze_status_keep_second = 3 * 24 * 3600L; // 3d

    /**
     * Enable statistics collection profile
     */
    @ConfField(mutable = true)
    public static boolean enable_statistics_collect_profile = false;

    /**
     * Check expire partition statistics data when StarRocks start up
     */
    @ConfField(mutable = true)
    public static boolean statistic_check_expire_partition = true;

    /**
     * Clear stale partition statistics data job work interval
     */
    @ConfField(mutable = true)
    public static long clear_stale_stats_interval_sec = 12 * 60 * 60L; // 12 hour

    /**
     * The collect thread work interval
     */
    @ConfField(mutable = true)
    public static long statistic_collect_interval_sec = 10L * 60L; // 10m

    @ConfField(mutable = true, comment = "The interval to persist predicate columns state")
    public static long statistic_predicate_columns_persist_interval_sec = 60L;

    @ConfField(mutable = true, comment = "The TTL of predicate columns in hours; entries older than this are " +
            "removed by vacuum. A negative value (e.g. -1) disables predicate column vacuum.")
    public static long statistic_predicate_columns_ttl_hours = 24;

    @ConfField(mutable = true, comment = "Enable predicate columns collection. If disabled, predicate columns " +
            "will not be recorded during query optimization")
    public static boolean enable_predicate_columns_collection = true;

    @ConfField(mutable = true, comment = "Enable predicate columns collection for external (non-native) tables. " +
            "If disabled, external table predicate columns will not be recorded during query optimization")
    public static boolean enable_external_predicate_columns_collection = true;

    @ConfField(mutable = true, comment = "Collect statistics of the STRUCT subfield paths (s.a) of external tables " +
            "automatically: record the paths that queries filter or join on as predicate columns, collect them in " +
            "ANALYZE ... PREDICATE COLUMNS, and let a query trigger the collection of the paths its scans filter on " +
            "or project. VARIANT paths are collected this way only when enable_external_variant_path_statistics is " +
            "also on. Statistics collected by an explicit ANALYZE TABLE t (s.a) are used either way")
    public static boolean enable_external_subfield_statistics_auto_collection = false;

    @ConfField(mutable = true, comment = "Allow statistics of the VARIANT paths (v.a) of external tables: an explicit " +
            "ANALYZE TABLE t (v.a) collects them, and scans that read a path use them. With " +
            "enable_external_subfield_statistics_auto_collection also on, a query may trigger their collection. " +
            "Off by default: collecting a VARIANT path decodes the whole VARIANT value of every row")
    public static boolean enable_external_variant_path_statistics = false;

    @ConfField(mutable = true, comment = "The TTL of external table predicate columns in hours; entries older " +
            "than this are removed by vacuum. A negative value (e.g. -1) disables vacuum. Defaults to a week " +
            "since external table ANALYZE runs far less frequently than internal tables, so a short TTL " +
            "(like the internal table's 24h default) would evict usage info between two collections.")
    public static long statistic_external_predicate_columns_ttl_hours = 168;

    @ConfField(mutable = true, comment = "The TTL of the in-memory cache used to serve external predicate " +
            "columns queries (e.g. from auto ANALYZE column selection), in seconds")
    public static long statistic_external_predicate_columns_cache_ttl_sec = 300;

    @ConfField(mutable = true, comment = "If enabled, FE will always collect optimizer timer traces during plan " +
            "generation and dump them to logs when plan generation fails (e.g. CBO timeout) for diagnosis.")
    public static boolean enable_dump_optimizer_trace_on_error = false;

    @ConfField(mutable = true, comment = "Whether to push down non-grouped aggregations below Union " +
            "in the physical plan")
    public static boolean push_down_non_grouped_aggregate_below_union = false;

    /**
     * Num of thread to handle statistic collect(analyze command)
     */
    @ConfField(mutable = true)
    public static int statistic_analyze_task_pool_size = 3;

    /**
     * statistic collect query timeout (in seconds)
     * This is the total timeout for the entire analyze job, not for individual SQL tasks.
     * Each SQL task within the job will use the remaining time based on the job start time.
     */
    @ConfField(mutable = true)
    public static long statistic_collect_query_timeout = 3600; // 1h

    @ConfField
    public static long statistic_cache_columns = 100000;

    /**
     * The max number of io tasks for each connector operator in collect statistic
     */
    @ConfField(mutable = true)
    public static int collect_stats_io_tasks_per_connector_operator = 4;

    /**
     * The size of the thread-pool which will be used to refresh statistic caches
     */
    @ConfField
    public static int statistic_cache_thread_pool_size = 5;

    @ConfField
    public static int slot_manager_response_thread_pool_size = 16;

    @ConfField
    public static long statistic_dict_columns = 100000;

    // Max total bytes of the global dict cache (CacheDictManager).
    @ConfField(mutable = true)
    public static long low_cardinality_dict_cache_max_bytes = 1024L * 1024 * 1024;

    @ConfField
    public static int dict_collect_thread_pool_size = 16;

    @ConfField
    public static int dict_collect_queue_size = 4096;

    // Dictionary Collection Rejection Policy
    // ignore: ignore the task and print the log.
    // queue: Queue until the task is consumed. The maximum length is dict_collect_queue_size.
    @ConfField
    public static String dict_collect_reject_policy = "ignore";

    @ConfField
    public static int low_cardinality_threshold = 255;

    // Global-dictionary thrash guard.
    // A "rolling low-cardinality" column (distinct values stay under low_cardinality_threshold at any
    // instant but the value set keeps rotating, e.g. an id whose active set churns) never trips the
    // cardinality blacklist, yet every load introduces values missing from the current global dict and
    // invalidates it. Each invalidation forces a full MetaScan re-collection, wasting IO and, on
    // shared-data, hammering the segment metadata cache lock. This guard detects a dictionary that is
    // invalidated too often and forbids collecting it, so it stops thrashing.
    @ConfField(mutable = true, comment = "Enable the global-dictionary thrash guard that forbids " +
            "dictionaries which keep getting invalidated and re-collected.")
    public static boolean enable_dict_thrash_guard = true;

    @ConfField(mutable = true, comment = "Sliding time window (in seconds) used by the global-dictionary " +
            "thrash guard to count how often a column dictionary is invalidated.")
    public static int dict_thrash_guard_window_sec = 60;

    @ConfField(mutable = true, comment = "If a column dictionary is invalidated at least this many times " +
            "within dict_thrash_guard_window_sec, the thrash guard forbids collecting it. Set to 0 to " +
            "disable the count check while keeping the guard enabled.")
    public static int dict_thrash_guard_threshold = 5;

    @ConfField(mutable = true, comment = "Minimum interval, in seconds, between two min/max statistics " +
            "collections for the same column. Min/max stats are collected on demand via a [_META_] " +
            "MetaScan that reads every segment's zone-map metadata; a frequently loaded column would " +
            "otherwise re-scan on every load. Within the interval the min/max optimization is skipped " +
            "rather than re-collected (a stale value is never served). Set to 0 to disable throttling.")
    public static int min_max_stats_collect_interval_sec = 60;

    @ConfField(mutable = true, comment = "Do not collect min/max statistics for a table with more tablets than " +
            "this. Min/max stats are collected via a [_META_] MetaScan over the whole table, whose planning " +
            "(tablet locations, scan ranges) and execution cost grow with the tablet count. Such a table gets no " +
            "min/max optimization (compressed group-by key, min()/max() folding), but a value already cached for " +
            "the current data version is still used. A skip is not cached, so a raised limit applies within " +
            "min_max_stats_collect_interval_sec. Set to 0 or a negative value to disable the limit.")
    public static int min_max_stats_collect_max_tablets = 50000;

    @ConfField(mutable = true, comment = "Do not collect low-cardinality global dictionaries for a table with more " +
            "tablets than this. A dictionary is collected via a [_META_] MetaScan over the whole table, whose " +
            "planning (tablet locations, scan ranges) and execution cost grow with the tablet count, whatever " +
            "partitions the query reads. String columns of such a table get no low-cardinality optimization, but a " +
            "dictionary that is already cached and valid is still used. Set to 0 or a negative value to disable " +
            "the limit.")
    public static int dict_collect_max_tablets = 50000;

    /**
     * The column statistic cache update interval
     */
    @ConfField(mutable = true)
    public static long statistic_update_interval_sec = 24L * 60L * 60L;

    @ConfField(mutable = true)
    public static boolean enable_statistic_cache_refresh_after_write = false;

    @ConfField
    public static boolean enable_statistic_cache_metrics = false;

    @ConfField(mutable = true, comment = "When replaying external-table statistics journals on followers " +
            "(and during restart recovery), invalidate the connector statistics cache by the table UUID " +
            "persisted in the journal and reload it lazily on the next query, instead of eagerly refreshing " +
            "it. Eager refresh resolves external table metadata (MetadataMgr.getTable), which may block the " +
            "replayer thread on HMS/object storage. Disabled by default to preserve the legacy eager-refresh " +
            "behavior; journals without a persisted UUID always fall back to eager refresh regardless of this flag.")
    public static boolean enable_external_stats_lazy_refresh_on_replay = false;

    @ConfField(mutable = true)
    public static long statistic_collect_too_many_version_sleep = 600000; // 10min
    /**
     * Enable full statistics collection
     */
    @ConfField(mutable = true)
    public static boolean enable_collect_full_statistic = true;

    /**
     * Statistics collection threshold
     */
    @ConfField(mutable = true)
    public static double statistic_auto_collect_ratio = 0.8;

    @ConfField(mutable = true)
    public static long statistic_full_collect_buffer = 1024L * 1024 * 20; // 20MB

    // If the health in statistic_full_collect_interval is lower than this value,
    // choose collect sample statistics first
    @ConfField(mutable = true)
    public static double statistic_auto_collect_sample_threshold = 0.3;

    @ConfField(mutable = true, comment = "Tolerate some percent of failure for a large table, it will not affect " +
            "the job status but improve the robustness")
    public static double statistic_full_statistics_failure_tolerance_ratio = 0.05;

    @ConfField(mutable = true, comment = "Enable V2 health calculation based on changed rows")
    public static boolean statistic_partition_healthy_v2 = true;

    @ConfField(mutable = true, comment = "Health threshold for partitions")
    public static double statistic_partition_health__v2_threshold = 0.95;

    @ConfField(mutable = true)
    public static long statistic_auto_collect_small_table_size = 5L * 1024 * 1024 * 1024; // 5G

    @ConfField(mutable = true)
    public static long statistic_auto_collect_small_table_rows = 10000000; // 10M

    @ConfField(mutable = true, comment = "If the number of columns of table exceeds it, use predicate-columns strategy")
    public static int statistic_auto_collect_predicate_columns_threshold = 32;

    @ConfField(mutable = true, comment = "The interval of auto stats for small tables")
    public static long statistic_auto_collect_small_table_interval = 0; // unit: second, default 0

    @ConfField(mutable = true, comment = "The interval of auto collecting histogram statistics")
    public static long statistic_auto_collect_histogram_interval = 3600L * 1; // 1h

    @ConfField(mutable = true, comment = "The interval of auto stats for large tables")
    public static long statistic_auto_collect_large_table_interval = 3600L * 12; // unit: second, default 12h

    /**
     * Full statistics collection max data size
     */
    @ConfField(mutable = true)
    public static long statistic_max_full_collect_data_size = 100L * 1024 * 1024 * 1024; // 100G

    @ConfField(mutable = true, comment = "If full analyze predicate columns instead of sample all columns")
    public static boolean statistic_auto_collect_use_full_predicate_column_for_sample = true;

    @ConfField(mutable = true, comment = "max columns size of full analyze predicate columns instead of sample all columns")
    public static int statistic_auto_collect_max_predicate_column_size_on_sample_strategy = 16;

    /**
     * The row count threshold for deciding between SAMPLE and FULL statistics collection.
     * Default 200,000 rows (20w).
     * - If loaded/changed rows > this threshold: Use SAMPLE statistics collection
     * - If loaded/changed rows <= this threshold: Use FULL statistics collection
     * Used in conjunction with enable_statistic_collect_on_first_load.
     */
    @ConfField(mutable = true)
    public static long statistic_sample_collect_rows = 200000;

    @ConfField(mutable = true)
    public static double statistics_min_sample_row_ratio = 0.01;

    @ConfField(mutable = true, comment = "The NDV estimator: DUJ1/GEE/LINEAR/POLYNOMIAL")
    public static String statistics_sample_ndv_estimator =
            NDVEstimator.NDVEstimatorDesc.defaultConfig().name();

    @ConfField(mutable = true, comment = "Declared-length threshold above which a string column " +
            "is collected by its own dedicated statistics SQL during statistics collection. " +
            "Disabled by default (0); set a positive value to enable the isolation.")
    public static long statistics_large_string_column_merge_threshold = 0;

    /**
     * The partition size of sample collect, default 300 partitions
     */
    @ConfField(mutable = true)
    public static int statistic_sample_collect_partition_size = 300;

    @ConfField(mutable = true, comment = "The change ratio threshold for triggering statistics collection. " +
            "For INSERT OVERWRITE: deltaRatio = |targetRows - sourceRows| / (sourceRows + 1). " +
            "For first load by INSERT: deltaRatio = loadRows / (totalRows + 1), where totalRows is the sum of FE " +
            "row counts of the candidate first-load logical partitions. " +
            "For UPDATE: deltaRatio = loadRows / (totalRows + 1). " +
            "totalRows uses a positive table statistics row count, otherwise affected partitions' FE row counts. " +
            "If deltaRatio < this threshold (default 0.1 or 10%), statistics collection is skipped. " +
            "Used in conjunction with enable_statistic_collect_on_first_load.")
    public static double statistic_sample_collect_ratio_threshold_of_first_load = 0.1;

    @ConfField(mutable = true)
    public static boolean statistic_use_meta_statistics = true;

    @ConfField(mutable = true, comment = "collect multi-column combined statistics max column nums")
    public static int statistics_max_multi_column_combined_num = 10;

    @ConfField(mutable = true, comment = "Whether to allow manual collection of the NDV of array columns")
    public static boolean enable_manual_collect_array_ndv = false;

    @ConfField(mutable = true, comment = "Whether to allow auto collection of the NDV of array columns")
    public static boolean enable_auto_collect_array_ndv = false;

    @ConfField(mutable = true, comment = "Maximum number of partitions to include in partition_id filter " +
            "when loading statistics. If a table has more partitions than this threshold, " +
            "the partition_id filter will be skipped to avoid performance overhead. Default 1000.")
    public static int statistic_load_max_partition_filter_num = 1000;

    @ConfField(mutable = true, comment = "Synchronously load statistics (may cause query delay)")
    public static boolean enable_sync_statistics_load = false;

    @ConfField(mutable = true, comment = "Timeout to synchronously wait for stats " +
            "(when `enable_sync_statistics_load` is enabled)")
    public static int sync_statistics_load_timeout_ms = 5000;

    @ConfField(mutable = true, comment = "Total timeout budget per query to synchronously wait for stats " +
            "(when `enable_sync_statistics_load` is enabled). A negative value uses `sync_statistics_load_timeout_ms`.")
    public static int sync_statistics_load_per_query_budget_ms = -1;

    /**
     * default bucket size of histogram statistics
     */
    @ConfField(mutable = true)
    public static long histogram_buckets_size = 64;

    /**
     * default most common value size of histogram statistics
     */
    @ConfField(mutable = true)
    public static long histogram_mcv_size = 100;

    /**
     * default sample ratio of histogram statistics
     */
    @ConfField(mutable = true)
    public static double histogram_sample_ratio = 0.1;

    /**
     * Max row count of histogram statistics
     */
    @ConfField(mutable = true)
    public static long histogram_max_sample_row_count = 10000000;

    /**
     * collect distinct count in histogram buckets
     */
    @ConfField(mutable = true)
    public static String histogram_collect_bucket_ndv_mode = "none";

    @ConfField(mutable = true, comment = "Maximum buffered SQL size in bytes for one histogram statistics batch insert")
    public static long histogram_batch_insert_buffer_size = 20L * 1024 * 1024;

    @ConfField(mutable = true, comment = "Use table sample instead of row-level bernoulli sample to collect statistics")
    public static boolean enable_use_table_sample_collect_statistics = true;

    @ConfField(mutable = true)
    public static long connector_table_query_trigger_analyze_small_table_rows = 10000000; // 10M

    @ConfField(mutable = true)
    public static long connector_table_query_trigger_analyze_small_table_interval = 2 * 3600; // unit: second, default 2h

    @ConfField(mutable = true)
    public static long connector_table_query_trigger_analyze_large_table_interval = 12 * 3600; // unit: second, default 12h

    @ConfField(mutable = true)
    public static int connector_table_query_trigger_analyze_max_running_task_num = 2;

    @ConfField(mutable = true)
    public static long connector_table_query_trigger_analyze_max_pending_task_num = 100;

    // A query-triggered analyze that fails leaves the statistics it was collecting still missing, so the
    // next query asks for it again and the scheduler runs it again one tick later - a retry every
    // connector_table_query_trigger_task_schedule_interval seconds, for as long as the failure lasts. The
    // interval settings above cannot stop it: they are measured against metadata a failed job never wrote.
    // After each consecutive failure the table is left alone for twice as long, starting at a minute and
    // stopping at this ceiling; one success clears it. Manual ANALYZE is never held back.
    @ConfField(mutable = true, comment = "Longest a table whose query-triggered analyze keeps failing is " +
            "left alone before being tried again; the wait doubles from one minute up to this value and is " +
            "reset by a successful collection. <= 0 disables the backoff and retries on every schedule tick.")
    public static long connector_table_query_trigger_analyze_failure_backoff_max_second = 1800; // default 30min

    @ConfField(mutable = true)
    public static long connector_table_query_trigger_task_schedule_interval = 30; // unit: second, default 30s

    // A sampled external table (more partitions than statistic_sample_collect_partition_size) keeps being collected
    // by the queries that use it: each query-triggered collection adds up to that many partitions that have no
    // statistics yet, until every partition, or the limit below, is covered. Stale partitions are refreshed at the
    // usual intervals, the oldest statistics first.
    @ConfField(mutable = true, comment = "Whether query-triggered collections of a sampled external table add " +
            "partitions that have no statistics yet, instead of sampling the same partitions again")
    public static boolean enable_connector_query_trigger_extend_sample = true;

    @ConfField(mutable = true, comment = "At most this many partitions of a sampled external table are covered by " +
            "adding partitions in query-triggered collections; the rest is estimated. <= 0 means no limit")
    public static int connector_table_query_trigger_max_sample_partitions = 3000;

    // Query-triggered histogram (MCV + buckets) collection for Iceberg and Delta Lake tables (not Hive yet: its
    // statistics scans are not capped). A query whose statistics lookup finds a filtered or joined column without a
    // fresh histogram queues a background ANALYZE ... UPDATE HISTOGRAM for it on the leader, in a queue separate from
    // the column statistics one. Also needs the session's enable_query_trigger_analyze.
    @ConfField(mutable = true, comment = "Collect MCV and histogram buckets of external table predicate columns in " +
            "the background when a query uses them")
    public static boolean enable_connector_query_trigger_histogram = false;

    @ConfField(mutable = true, comment = "At most this many columns of a table per query-triggered histogram " +
            "collection, the lowest NDV/rows first")
    public static int connector_query_trigger_histogram_max_columns = 4;

    @ConfField(mutable = true, comment = "A column whose NDV is above this fraction of its table's rows gets no " +
            "query-triggered histogram: its values are nearly unique, so most common values tell nothing")
    public static double connector_query_trigger_histogram_max_ndv_ratio = 0.1;

    @ConfField(mutable = true, comment = "Seconds a query-triggered histogram is kept before it is collected again")
    public static long connector_query_trigger_histogram_interval = 86400; // unit: second, default 1 day

    @ConfField(mutable = true, comment = "Maximum number of query-triggered histogram collections running at once")
    public static int connector_query_trigger_histogram_max_running_task_num = 2;

    @ConfField(mutable = true, comment = "Maximum number of tables waiting for a query-triggered histogram collection")
    public static int connector_query_trigger_histogram_max_pending_task_num = 100;

    // Bounded-cost external-table statistics collection (Iceberg first). Each per-(partition, column)
    // statistics scan carries these caps; a scan stops as soon as any positive cap is reached (soft cap:
    // the last split may overshoot). Small partitions/tables finish within budget and stay complete, while
    // an oversized single partition or unpartitioned table is truncated to a bounded, degraded sample
    // instead of failing/timing out. All three <= 0 disables the mechanism (the single rollback switch).
    // bytes_cap is the primary budget: task.length() is precise and available on every FileScanTask, and
    // scan time correlates with bytes more than rows. Calibrate against column count - a partition runs one
    // independent scan per column (see design 2.6), so the real cost is roughly bytes_cap x column count.
    @ConfField(mutable = true, comment = "Per statistics-scan byte budget for external-table analyze; " +
            "<= 0 means unlimited. Primary bounded-cost budget, calibrate against collected column count.")
    public static long connector_table_analyze_scan_bytes_cap = 2L * 1024 * 1024 * 1024; // 2GB

    @ConfField(mutable = true, comment = "Per statistics-scan file-count budget for external-table analyze; " +
            "<= 0 means unlimited. Secondary budget to cap opening too many small remote files.")
    public static long connector_table_analyze_scan_files_cap = 1000;

    // rows_cap is auxiliary only: split row counts can only be estimated (recordCount is per-file, not
    // per-split), so it is a soft assist rather than the primary budget. Default aligns with
    // connector_table_query_trigger_analyze_small_table_rows (10M).
    @ConfField(mutable = true, comment = "Per statistics-scan estimated-row budget for external-table analyze; " +
            "<= 0 means unlimited. Auxiliary soft budget only (row counts are estimated).")
    public static long connector_table_analyze_scan_rows_cap = 10000000; // 10M

    // A statistics scan cut by the caps above picks its files by hash over every file it could read, which means
    // listing them all; this bounds that listing to this many times the files cap, so FE planning work stays
    // bounded on a table with very many files. Past it the sample is picked among the files listed so far. A
    // ratio rather than a count keeps the share of listed files that is read the same when the files cap moves.
    @ConfField(mutable = true, comment = "A capped external-table statistics scan lists at most this many times " +
            "connector_table_analyze_scan_files_cap files to pick its sample from; past that the sample is picked " +
            "among the files listed so far. <= 0, or no files cap, means unlimited.")
    public static long connector_table_analyze_sample_enumeration_ratio = 100;

    // Small partitions are collected several to one query (grouped by partition) instead of one query each,
    // as long as their metadata row counts fit the rows cap together. Iceberg only; 1 turns it off, and with it the
    // queries that take several partitions to use statistic_collect_parallel, which this value does not bound.
    @ConfField(mutable = true, comment = "Max small partitions collected by one scan of an external-table " +
            "analyze query; 1 means one query per partition.")
    public static int connector_table_analyze_partitions_per_query = 16;

    // The most analyzed partitions of an external table column whose per-partition statistics the FE keeps one by
    // one (about 48 bytes each) for row count estimates; over it the estimate falls back to the whole-table
    // statistics. 0 turns them off. A change applies to the statistics loaded after it.
    @ConfField(mutable = true, comment = "Max analyzed partitions of an external table column whose per-partition " +
            "statistics the FE keeps for row count estimates.")
    public static long connector_partition_summary_max_partitions = 200000;

    // The same limit for a table that can merge a partition column per value (an Iceberg identity partition column):
    // over it, that column keeps one entry per value (all the partitions of a tenant in one) instead of one per
    // partition, so a filter on it is still counted exactly and the limit can be much lower. Over as many values, or
    // on another column, the estimate falls back. 0 turns them off.
    @ConfField(mutable = true, comment = "Max analyzed partitions of an external table column whose per-partition " +
            "statistics the FE keeps for row count estimates, for a table that can merge them per value of a " +
            "partition column above it (Iceberg identity partition columns).")
    public static long connector_partition_summary_mergeable_max_partitions = 20000;

    // The per-partition statistics are read from the statistics table by queries of their own, on the threads that load
    // the column statistics cache for every table. Without a ceiling of their own they inherit
    // statistic_collect_query_timeout (an hour by default), so a stuck one would hold a loader thread, and the loads of
    // other tables waiting on it, that long. They return in well under a second; a column whose read times out keeps
    // its other statistics, as one over the partition limit does.
    @ConfField(mutable = true, comment = "Timeout in seconds of the queries that read the per-partition statistics of " +
            "an external table column into the statistics cache; <= 0 uses statistic_collect_query_timeout.")
    public static long connector_partition_summary_load_timeout_second = 60;

    // "cte": one scan shared by one aggregation per column; "agg": one aggregation for all columns, unpivoted.
    @ConfField(mutable = true, comment = "SQL shape of external-table analyze collection queries: cte or agg.")
    public static String connector_table_analyze_collect_sql_shape = "agg";

    // Upper bound for pipeline_dop on a statistics query of several scan branches, whether they split the columns
    // of one task or read several partitions. Such a query gets
    // min(this, max(1, statistic_collect_parallel / branchCount)); a query of a single scan keeps the configured
    // parallelism. Values below 1 are treated as 1.
    @ConfField(mutable = true, comment = "Maximum pipeline_dop for an external-table analyze query split into " +
            "column scan branches; the effective value is min(this, max(1, statistic_collect_parallel / branches)).")
    public static int connector_table_analyze_branch_pipeline_dop_limit = 4;

    // ANALYZE SAMPLE reads partitions holding a partition column's null value, and those much larger than the
    // rest, as a stratum of their own. The null-value ones are always read; the large ones add at most this share
    // to what the sample reads. 0 turns stratification off.
    @ConfField(mutable = true, comment = "Share of the sampled read that ANALYZE SAMPLE may add to read partitions " +
            "much larger than the rest as their own stratum (null-value partitions are always read); " +
            "0 disables stratified sampling.")
    public static double connector_table_analyze_sample_outlier_budget_ratio = 0.05;

    // A collection query reads one partition under the scan caps above into constant-size sketches and in
    // practice returns in well under a second. Without a ceiling of its own each one inherits whatever is
    // left of statistic_collect_query_timeout - the budget for the entire job - so a single stuck query can
    // spend it all and leave every partition after it uncollected. The default is a tenth of the default job
    // budget: far above anything the scan caps can produce, while still bounding one query's share of the
    // job. Mutable so a cold or distant object store can be given more room without a restart.
    @ConfField(mutable = true, comment = "Per-query timeout for external-table analyze collection queries; " +
            "<= 0 means no separate ceiling and a query may use the job's whole remaining budget. Always " +
            "additionally bounded by statistic_collect_query_timeout.")
    public static long connector_table_analyze_query_timeout = 360; // unit: second, default 6min

    // A collection query that a backend rejects for want of memory is waited out rather than counted as a
    // failed partition, because the shortage is caused by other work and passes on its own. That only holds
    // for a spike. Under a sustained shortage every query is rejected, and without a ceiling the job would
    // sleep away its whole deadline (statistic_collect_query_timeout, an hour by default) while holding one
    // of the few analyze slots - no statistics collected, and none collectable for any other table either.
    // This caps the total time one job may spend waiting; past it the job stops waiting, its failures count
    // against statistic_full_statistics_failure_tolerance_ratio as they did before retries existed, and it
    // ends early enough to be re-triggered once the cluster has room again. The default covers a spike
    // lasting minutes - the one this was written for cleared in about a second.
    @ConfField(mutable = true, comment = "Total time an external-table analyze job may spend waiting for a " +
            "backend to free memory before it stops retrying; <= 0 means unlimited waiting, bounded only by " +
            "statistic_collect_query_timeout.")
    public static long connector_table_analyze_memory_backoff_budget_second = 300; // unit: second, default 5min

    // A collection that is cut short still writes rows for the partitions it read, and metadata saying how
    // many partitions that was, so the read path scales them correctly. Below some coverage that stops
    // being worth doing: row counts extrapolate, but NDV does not, and NDV is what join cardinality
    // estimates are most sensitive to. A column collected from a twentieth of its partitions would give
    // the optimizer an NDV roughly twenty times too small, stated as fact. Recording nothing for it
    // instead falls back to the connector's own table metadata, which supplies an accurate row count and
    // no NDV - a default selectivity rather than a confidently wrong one. Measured against what the
    // collection asked for, so a sample is not "sparse" merely for being a sample.
    @ConfField(mutable = true, comment = "Least fraction of the partitions an external-table analyze asked " +
            "for that must actually be collected before a column's statistics are recorded; below it the " +
            "column is left to the connector's own table metadata. <= 0 records whatever was collected.")
    public static double connector_table_analyze_min_column_coverage_ratio = 0.5;

    // An external-table analyze deletes the statistics of partitions that are no longer in the table's partition
    // list, since the read path aggregates every partition's rows and a dropped partition's would otherwise keep
    // skewing NDV, row count and min/max. A partition's rows are deleted only once none of them has been written
    // for this long: the partition list a job holds can lag the table, and a concurrent job that saw a newer
    // snapshot may just have collected a partition this job does not know about yet.
    @ConfField(mutable = true, comment = "External-table analyze deletes the column statistics of partitions " +
            "that no longer exist once none of their rows has been written for this many seconds; " +
            "<= 0 disables the cleanup.")
    public static long connector_table_analyze_dropped_partition_stats_grace_second = 86400; // default 1 day

    // The cleanup above only runs at the end of a collection, so a partition dropped after the table's last
    // collection (or still inside the grace at it) keeps its statistics until the next one. The leader also runs
    // the same cleanup periodically, at most once per this interval, over a bounded number of tables per round.
    @ConfField(mutable = true, comment = "Interval at which the leader FE periodically deletes the column " +
            "statistics of dropped partitions of external tables, independent of collections; <= 0 disables " +
            "the periodic cleanup.")
    public static long connector_table_analyze_dropped_partition_stats_cleanup_interval_second = 3600;

    /**
     * If set to true, Planner will try to select replica of tablet on same host as this Frontend.
     * This may reduce network transmission in following case:
     * 1. N hosts with N Backends and N Frontends deployed.
     * 2. The data has N replicas.
     * 3. High concurrency queries are sent to all Frontends evenly
     * In this case, all Frontends can only use local replicas to do the query.
     */
    @ConfField(mutable = true)
    public static boolean enable_local_replica_selection = false;

    /**
     * This will limit the max recursion depth of hash distribution pruner.
     * eg: where `a` in (5 elements) and `b` in (4 elements) and `c` in (3 elements) and `d` in (2 elements).
     * a/b/c/d are distribution columns, so the recursion depth will be 5 * 4 * 3 * 2 = 120, larger than 100,
     * So that distribution pruner will not work and just return all buckets.
     * <p>
     * Increase the depth can support distribution pruning for more elements, but may cost more CPU.
     */
    @ConfField(mutable = true)
    public static int max_distribution_pruner_recursion_depth = 100;

    /**
     * Used to limit num of partition for one batch partition clause or one load for expression partition
     */
    @ConfField(mutable = true, aliases = {"auto_partition_max_creation_number_per_load"})
    public static long max_partitions_in_one_batch = 4096;

    /**
     * Used to limit num of partition for automatic partition table automatically created
     */
    @ConfField(mutable = true, aliases = {"max_automatic_partition_number"})
    public static long max_partition_number_per_table = 100000;

    /**
     * Maximum time in milliseconds to wait for an alter job in FINISHED_REWRITING state to
     * complete before auto partition creation gives up. This applies when auto partition
     * creation tries to cancel a conflicting schema change but the job is in FINISHED_REWRITING
     * state (Lake table specific), which means the data rewriting is done and the job will
     * complete naturally. The actual wait time is capped by min(this value, requestTimeout/2).
     * Set to 0 to disable waiting (auto partition creation will fail immediately).
     */
    @ConfField(mutable = true)
    public static long auto_partition_wait_alter_finish_timeout_ms = 5000;

    /**
     * If true, partition creation (manual ALTER TABLE ADD PARTITION, automatic creation during
     * load, dynamic-partition scheduler) is allowed to proceed concurrently with alter jobs that
     * declare allowConcurrentPartitionCreation() (currently the shared-data ADD/DROP INDEX
     * fast-path jobs), and with the transient UPDATING_META state of fast schema evolution,
     * instead of rejecting the DDL or cancelling the alter job. Set to false to restore the
     * legacy exclusive behavior.
     */
    @ConfField(mutable = true)
    public static boolean enable_concurrent_add_partition_during_alter = true;

    /**
     * Used to limit num of partition for load open partition number
     */
    @ConfField(mutable = true)
    public static long max_load_initial_open_partition_number = 4096;

    /**
     * enable automatic bucket for random distribution table
     */
    @ConfField(mutable = true)
    public static boolean enable_automatic_bucket = true;

    /**
     * default bucket size of automatic bucket table
     */
    @ConfField(mutable = true)
    public static long default_automatic_bucket_size = 1024 * 1024 * 1024L;

    /**
     * Used to limit num of agent task for one be. currently only for drop task.
     */
    @ConfField(mutable = true)
    public static int max_agent_tasks_send_per_be = 10000;

    /**
     * min num of thread to refresh hive meta
     */
    @ConfField
    public static int hive_meta_cache_refresh_min_threads = 50;

    /**
     * num of thread to handle hive meta load concurrency.
     */
    @ConfField
    public static int hive_meta_load_concurrency = 4;

    /**
     * The interval of lazy refreshing hive metastore cache
     */
    @ConfField
    public static long hive_meta_cache_refresh_interval_s = 60;

    /**
     * Implicit for users
     * Hive metastore cache ttl
     */
    @ConfField
    public static long hive_meta_cache_ttl_s = 3600L * 24L;

    /**
     * Implicit for users
     * Remote file's metadata from hdfs or s3 cache ttl
     */
    @ConfField
    public static long remote_file_cache_ttl_s = 3600 * 24L;

    /**
     * The maximum number of partitions to fetch from the metastore in one RPC.
     */
    @ConfField(mutable = true)
    public static int max_hive_partitions_per_rpc = 5000;

    @ConfField(mutable = true, comment = "Enable pushing down Hive STRING partition filters (=, IN, AND, OR) " +
            "to HMS via get_partitions_by_filter.")
    public static boolean enable_hms_partition_filter_pushdown = false;

    @ConfField(mutable = true, comment = "Maximum number of partitions that may be fetched via HMS " +
            "get_partitions_by_filter before falling back to listPartitionNames (checked by requesting N + 1 " +
            "partitions, clamped to 32766). Set to 0 to disable filter pushdown, or -1 to pass unlimited (-1) " +
            "to HMS in environments using a server-side MetaStoreFilterHook that trims partitions after max_parts.")
    public static int hms_partition_filter_pushdown_max_partitions = 1000;

    /**
     * The interval of lazy refreshing remote file's metadata cache
     */
    @ConfField
    public static long remote_file_cache_refresh_interval_s = 60;

    /**
     * Number of threads to load remote file's metadata concurrency.
     */
    @ConfField
    public static int remote_file_metadata_load_concurrency = 32;

    /**
     * Hive MetaStore Client socket timeout in seconds.
     */
    @ConfField
    public static long hive_meta_store_timeout_s = 10L;

    /**
     * If set to true, StarRocks will automatically synchronize hms metadata to the cache in fe.
     */
    @ConfField
    public static boolean enable_hms_events_incremental_sync = false;

    /**
     * HMS polling interval in milliseconds.
     */
    @ConfField
    public static int hms_events_polling_interval_ms = 5000;

    /**
     * Maximum number of events to poll in each RPC.
     */
    @ConfField(mutable = true)
    public static int hms_events_batch_size_per_rpc = 500;

    /**
     * If set to true, StarRocks will process events in parallel.
     */
    @ConfField(mutable = true)
    public static boolean enable_hms_parallel_process_evens = true;

    /**
     * Num of thread to process events in parallel.
     */
    @ConfField
    public static int hms_process_events_parallel_num = 4;

    /**
     * Enable background refresh all external tables all partitions metadata on internal catalog.
     */
    @ConfField(mutable = true)
    public static boolean enable_background_refresh_connector_metadata = true;

    /**
     * Enable background refresh all external tables all partitions metadata based on resource in internal catalog.
     */
    @ConfField
    public static boolean enable_background_refresh_resource_table_metadata = false;

    /**
     * Number of threads to refresh remote file's metadata concurrency.
     */
    @ConfField
    public static int background_refresh_file_metadata_concurrency = 4;

    /**
     * Number of threads used to dispatch asynchronous "refresh other FE" jobs from connector write paths.
     * These threads do not issue peer RPCs directly; they only run the top-level background refresh task.
     * Updates take effect on running FEs through ConfigRefreshDaemon without restart.
     */
    @ConfField(mutable = true)
    public static int refresh_other_fe_dispatch_executor_thread_num = 4;

    /**
     * Number of threads used to fan out "refresh other FE" RPCs to peer FEs.
     * This pool bounds cross-FE refresh concurrency for both synchronous and asynchronous callers.
     * Updates take effect on running FEs through ConfigRefreshDaemon without restart.
     */
    @ConfField(mutable = true)
    public static int refresh_other_fe_rpc_executor_thread_num = 4;

    /**
     * Max time a change to a table of an external catalog waits for the other FEs to drop their cached copy of the
     * table, so that a query on any FE sees the change once the statement returns. The statements that wait: on
     * Iceberg, INSERT, INSERT OVERWRITE, DELETE, UPDATE, MERGE, compaction, TRUNCATE, ALTER TABLE and DROP TABLE; on
     * Hive, INSERT, INSERT OVERWRITE, TRUNCATE, DROP TABLE and ADD PARTITION; on Paimon, INSERT, INSERT OVERWRITE,
     * TRUNCATE and DROP TABLE. 0 or less disables the wait. Replaces the per-connector configs, whose names are kept
     * as aliases.
     */
    @ConfField(mutable = true, aliases = {"iceberg_commit_invalidate_other_fe_timeout_ms",
            "hive_commit_invalidate_other_fe_timeout_ms", "paimon_commit_invalidate_other_fe_timeout_ms"})
    public static int external_table_commit_invalidate_other_fe_timeout_ms = 3000;

    /**
     * Background refresh external table metadata interval in milliseconds.
     */
    @ConfField(mutable = true)
    public static int background_refresh_metadata_interval_millis = 600000;

    /**
     * The duration of background refresh external table metadata since the table last access.
     */
    @ConfField(mutable = true)
    public static long background_refresh_metadata_time_secs_since_last_access_secs = 3600L * 24L;

    /**
     * Enable refresh hive partition statistics.
     * The `getPartitionColumnStats()` requests of hive metastore has a high latency, and some users env may return timeout.
     */
    @ConfField(mutable = true)
    public static boolean enable_refresh_hive_partitions_statistics = true;

    @ConfField(mutable = true, comment = "Max number of partitions in one partition column statistics request " +
            "to the hive metastore. A request for many partitions can be slow (e.g. AWS Glue serves it one " +
            "partition at a time) and time out as a whole, so the partitions are fetched in batches of this size.")
    public static int hive_partition_stats_rpc_batch_size = 100;

    @ConfField(mutable = true, comment = "How many times a partition column statistics batch that fails with a " +
            "transport error (e.g. a read timeout) is split in half and retried. Also applies to fetching " +
            "partitions by names, which is split at least down to single partitions because it must return all of " +
            "them. 0 disables the retry for both.")
    public static int hive_partition_stats_rpc_max_split_depth = 3;

    /**
     * Enable reuse spark column statistics.
     */
    @ConfField(mutable = true)
    public static boolean enable_reuse_spark_column_statistics = true;

    /**
     * size of iceberg worker pool
     */
    @ConfField(mutable = true)
    public static boolean enable_iceberg_custom_worker_thread = false;

    /**
     * size of iceberg worker pool
     */
    @ConfField(mutable = true)
    public static int iceberg_worker_num_threads = Runtime.getRuntime().availableProcessors();

    /**
     * size of iceberg table refresh pool
     */
    @ConfField(mutable = true)
    public static int iceberg_table_refresh_threads = 128;

    /**
     * interval to remove cached table in iceberg refresh cache
     */
    @ConfField(mutable = true)
    public static int iceberg_table_refresh_expire_sec = 86400;

    /**
     * How the FE ships an Iceberg table to the BE metadata table scanners. 0: the Java-serialized table only,
     * as before. 1: also a JSON form FE and BE of different versions can both read, while some alive BE or CN
     * runs another build than this FE (a rolling upgrade); such a BE reads the JSON one. 2: always the JSON form
     * too, and every BE reads it; for tests only (a BE without JSON support still reads the Java one).
     */
    @ConfField(mutable = true)
    public static int iceberg_metadata_table_payload_mode = 1;

    /**
     * The planning time, in milliseconds, one Iceberg scan may spend counting its rows from table metadata. Over the
     * partition summary a count predicted above it is not started and one running past it by half again gives up, the
     * scan then counting over the manifest list; over the manifest list a count predicted above it leaves its partition
     * conjuncts to the optimizer. 0 counts over the manifest list only; a negative value sets no limit.
     */
    @ConfField(mutable = true)
    public static long iceberg_scan_stats_planning_budget_ms = 500L;

    /**
     * The most partitions the metadata summary of one external table keeps. Of a table with more, the partitions with the
     * greatest values are kept, and the rows of the others by value ranges of one partition column (the first; of an
     * Iceberg table the first whose transform keeps the order). Of those others Hive reads a sample of at most
     * 1000: the rest are taken for the average of the sampled ones around them.
     */
    @ConfField(mutable = true)
    public static long connector_metadata_summary_max_partitions_per_table = 200_000L;

    /**
     * The most file entries one build of the metadata summary of an external table may read: from Iceberg and Paimon
     * manifests (data and delete files, and those the manifests list as removed), counted from the manifest list before
     * any manifest is read, and as the entries are read when it does not count them (Iceberg v1); the add files of a
     * Delta Lake version, counted as they are read. A table with more is not
     * summarized for an hour, or until this limit is raised: a build reads every entry, and one over millions of files
     * would hold a build thread for minutes. 0 or less sets no limit.
     */
    @ConfField(mutable = true)
    public static long connector_metadata_summary_max_data_files_per_build = 10_000_000L;

    /**
     * Share of the FE heap the metadata summaries of all external tables of this FE may take together, by their
     * estimated size; the least recently used summaries are dropped past it.
     */
    @ConfField(mutable = true)
    public static double connector_metadata_summary_memory_ratio = 0.05;

    /**
     * The threads building the metadata summaries of external tables in the background, apart from the pools that
     * plan scans and from ANALYZE. Read when the pool is first used.
     */
    @ConfField
    public static int connector_metadata_summary_build_threads = 2;

    /** The metadata summary builds that may wait for a thread; a request past it is dropped. */
    @ConfField
    public static int connector_metadata_summary_build_queue_size = 256;

    /**
     * The planning time, in milliseconds, one Delta Lake scan may spend counting its rows over the partition summary of
     * its version (built in the background) and, while there is none, reading the add-files of its snapshot for its
     * statistics when the table has no ANALYZE statistics. The files are read as a stream and only their aggregate is
     * kept; a collection running past the budget by half again gives up and the scan is planned with the default
     * statistics. The budget is checked between the files and batches read, not inside one read: a checkpoint or log
     * file not yet in the metadata cache is read whole first. A negative value sets no limit; 0 turns these statistics
     * off.
     */
    @ConfField(mutable = true)
    public static long delta_lake_scan_stats_planning_budget_ms = 500L;

    /**
     * The planning time, in milliseconds, one Paimon scan may spend counting its rows over the partition summary of its
     * snapshot (built in the background; while there is none, the snapshot's total record count is used) and planning
     * its splits for its row count when no count from metadata is available. The SDK planning is not interrupted:
     * a result finished past the budget by half again is dropped and the scan is planned with the default statistics.
     * A negative value sets no limit; 0 turns these statistics off.
     */
    @ConfField(mutable = true)
    public static long paimon_scan_stats_planning_budget_ms = 500L;

    /**
     * Whether to keep partition summaries of Hive tables (each partition's row count as the metastore records it) in
     * the background, and to count the rows of a scan over them.
     */
    @ConfField(mutable = true)
    public static boolean enable_hive_partition_summary = false;

    /**
     * How long, in seconds, the partition summary of a Hive table is used before a query over the table has it
     * refreshed in the background; it takes effect when enable_hive_partition_summary is true. The metastore has no
     * table version, so changes show up after a refresh. A refresh lists the partition names and reads only the new
     * partitions and at most 1000 recently created ones; every partition is read again once a day. Data files are never
     * read.
     */
    @ConfField(mutable = true)
    public static long hive_partition_summary_refresh_interval_sec = 600L;

    /**
     * iceberg metadata cache dir
     */
    @ConfField
    public static String iceberg_metadata_cache_disk_path = Config.STARROCKS_HOME_DIR + "/caches/iceberg";

    /**
     * iceberg metadata memory cache total size, default 0MB (turn off)
     */
    @ConfField
    public static long iceberg_metadata_memory_cache_capacity = 0L;

    /**
     * iceberg metadata memory cache expiration time, default 86500s
     */
    @ConfField
    public static long iceberg_metadata_memory_cache_expiration_seconds = 86500;

    /**
     * enable iceberg metadata disk cache, default false
     */
    @ConfField
    public static boolean enable_iceberg_metadata_disk_cache = false;

    /**
     * iceberg metadata disk cache total size, default 2GB
     */
    @ConfField
    public static long iceberg_metadata_disk_cache_capacity = 2147483648L;

    /**
     * iceberg metadata disk cache expire after access
     */
    @ConfField
    public static long iceberg_metadata_disk_cache_expiration_seconds = 7L * 24L * 60L * 60L;

    /**
     * iceberg metadata cache max entry size, default 0L (turn off)
     */
    @ConfField
    public static long iceberg_metadata_cache_max_entry_size = 0L;

    /**
     * Share of the FE heap for one cache of the data files of cached Iceberg manifests, shared by all Iceberg
     * catalogs, so it bounds their total however many catalogs there are. 0 (the default) keeps a cache per
     * catalog, sized by the catalog property iceberg_data_file_cache_memory_usage_ratio; above 0 that property is
     * ignored.
     */
    @ConfField
    public static double iceberg_data_file_cache_global_memory_ratio = 0;

    /**
     * Share of the FE heap for one cache of Iceberg delete files, shared by all Iceberg catalogs; the built delete
     * file indexes get the same share in a cache of their own, as per catalog. 0 (the default) keeps both per
     * catalog, sized by the catalog property iceberg_delete_file_cache_memory_usage_ratio; above 0 that property is
     * ignored.
     */
    @ConfField
    public static double iceberg_delete_file_cache_global_memory_ratio = 0;

    /**
     * Share of the FE heap for one cache of Iceberg partition maps, shared by all Iceberg catalogs. 0 (the default)
     * keeps a cache per catalog, sized by the catalog property iceberg_partition_cache_memory_usage_ratio; above 0
     * that property is ignored.
     */
    @ConfField
    public static double iceberg_partition_cache_global_memory_ratio = 0;

    /**
     * Share of the FE heap for one cache of parsed Delta Lake checkpoint files, shared by all Delta Lake catalogs,
     * so it bounds their total however many catalogs there are. 0 (the default) keeps a cache per catalog, sized by
     * the catalog property deltalake_checkpoint_meta_cache_memory_usage_ratio; above 0 that property is ignored.
     */
    @ConfField
    public static double deltalake_checkpoint_meta_cache_global_memory_ratio = 0;

    /**
     * Share of the FE heap for one cache of parsed Delta Lake log (JSON) files, shared by all Delta Lake catalogs.
     * 0 (the default) keeps a cache per catalog, sized by the catalog property
     * deltalake_json_meta_cache_memory_usage_ratio; above 0 that property is ignored.
     */
    @ConfField
    public static double deltalake_json_meta_cache_global_memory_ratio = 0;

    /**
     * Whether to enable commit queue for Iceberg tables to avoid concurrent commit conflicts.
     * <p>
     * Iceberg uses optimistic concurrency control (OCC) for metadata commits. When multiple threads
     * concurrently commit to the same table, conflicts can occur with errors like:
     * "Cannot commit: Base metadata location is not same as the current table metadata location".
     * <p>
     * When enabled, each Iceberg table has its own single-threaded executor for commit operations,
     * ensuring that commits to the same table are serialized and preventing OCC conflicts.
     * Different tables can commit concurrently, maintaining overall throughput.
     * <p>
     * This is a system-level optimization to improve reliability and should be enabled by default.
     * If disabled, concurrent commits may fail due to optimistic locking conflicts.
     */
    @ConfField(mutable = true)
    public static boolean enable_iceberg_commit_queue = true;

    /**
     * The timeout in seconds for waiting for an Iceberg commit operation to complete.
     * <p>
     * When using the commit queue (enable_iceberg_commit_queue=true), each commit operation
     * must complete within this timeout. If a commit takes longer than this timeout,
     * it will be cancelled and an error will be raised.
     * <p>
     * Factors that affect commit time include:
     * - Number of data files being committed
     * - Metadata size of the table
     * - Performance of the underlying storage (e.g., S3, HDFS)
     * <p>
     * Default: 300 seconds (5 minutes)
     */
    @ConfField(mutable = true)
    public static int iceberg_commit_queue_timeout_seconds = 300;

    /**
     * How many more times an Iceberg rewrite (rewrite_data_files) commit is retried, each time on a freshly
     * loaded table, after Iceberg's own commit retries (table property commit.retry.num-retries) all lost to
     * concurrent commits from other writers. Rounds back off exponentially from 1 second up to 30 seconds.
     * 0 disables the extra retries.
     */
    @ConfField(mutable = true)
    public static int iceberg_rewrite_commit_max_retries = 5;

    /**
     * The maximum number of pending commit operations per Iceberg table.
     * <p>
     * When using the commit queue (enable_iceberg_commit_queue=true), this limits the number
     * of commit operations that can be queued for a single table. When the limit is reached,
     * additional commit operations will execute in the caller thread (blocking until capacity available).
     * <p>
     * This configuration is read at FE startup and applies to newly created table executors.
     * Requires FE restart to take effect.
     * <p>
     * Increase this value if you expect many concurrent commits to the same table.
     * If this value is too low, commits may block in the caller thread during high concurrency.
     * <p>
     * Default: 1000
     */
    @ConfField(mutable = false)
    public static int iceberg_commit_queue_max_size = 1000;

    /**
     * `remove_orphan_files` only accepts an `older_than` earlier than `current time - this value` (in
     * seconds). A later `older_than` is rejected, because deleting files that recent can remove data a
     * concurrent write has not committed yet and leave the table unreadable.
     * <p>
     * Only an explicit `older_than` is bounded; omitting it keeps the procedure's own 7 day default.
     * <p>
     * Default: 86400 (24 hours)
     */
    @ConfField(mutable = true)
    public static long iceberg_remove_orphan_files_min_retention_seconds = 24L * 60L * 60L;

    /**
     * paimon metadata cache preheat, default false
     */
    @ConfField(mutable = true)
    public static boolean enable_paimon_refresh_manifest_files = false;

    /**
     * fe will call es api to get es index shard info every es_state_sync_interval_secs
     */
    @ConfField
    public static long es_state_sync_interval_second = 10;

    /**
     * connection and socket timeout for broker client
     */
    @ConfField
    public static int broker_client_timeout_ms = 120000;

    /**
     * Unused config field, leave it here for backward compatibility
     */
    @Deprecated
    @ConfField(mutable = true)
    public static boolean vectorized_load_enable = true;

    /**
     * Enable pipeline engine load
     */
    @Deprecated
    @ConfField(mutable = true)
    public static boolean enable_pipeline_load = true;

    /**
     * Whether the classic synchronous stream load (and routine load, which shares
     * StreamLoadPlanner) executes on the pipeline engine. Default false keeps the legacy
     * non-pipeline PlanFragmentExecutor path as the fallback. Feature-gated rollout of
     * stream-load-on-pipeline.
     */
    @ConfField(mutable = true)
    public static boolean enable_pipeline_stream_load = false;

    /**
     * Whether routine load tasks execute on the pipeline engine (BE-local, each task pinned to
     * its assigned BE which consumes Kafka/Pulsar into a StreamLoadPipe). Default false keeps the
     * legacy non-pipeline StreamLoadPlanner path.
     */
    @ConfField(mutable = true)
    public static boolean enable_pipeline_routine_load = false;

    /**
     * Enable shuffle load
     */
    @ConfField(mutable = true)
    public static boolean enable_shuffle_load = true;

    /**
     * Eliminate shuffle load by replicated storage
     */
    @ConfField(mutable = true)
    public static boolean eliminate_shuffle_load_by_replicated_storage = true;

    /**
     * Unused config field, leave it here for backward compatibility
     */
    @Deprecated
    @ConfField(mutable = true)
    public static boolean enable_vectorized_file_load = true;

    /**
     * Whether to collect routine load process metrics.
     * Be careful to turn this on, because this will call kafka api to get the partition's latest offset.
     */
    @ConfField(mutable = true)
    public static boolean enable_routine_load_lag_metrics = false;

    /**
     * Whether to collect routine load latency metrics.
     */
    @ConfField(mutable = true)
    public static boolean enable_routine_load_lag_time_metrics = false;

    @ConfField(mutable = true)
    public static boolean enable_collect_query_detail_info = false;

    //============================== Plan Feature Extraction BEGIN ========================================//
    @ConfField(mutable = true, comment = "Collect features of query plan into a log file")
    public static boolean enable_plan_feature_collection = false;
    @ConfField(mutable = true)
    public static boolean enable_query_cost_prediction = false;
    @ConfField(mutable = true)
    public static String query_cost_prediction_service_address = "http://localhost:5000";
    @ConfField(mutable = false)
    public static int query_cost_predictor_healthchk_interval = 30;

    @ConfField
    public static String feature_log_dir = Config.STARROCKS_HOME_DIR + "/log";
    @ConfField
    public static String feature_log_roll_interval = "DAY";
    @ConfField
    public static String feature_log_delete_age = "3d";
    @ConfField
    public static String feature_log_roll_file_index = "min";
    @ConfField
    public static int feature_log_delete_count = -1;
    @ConfField
    public static int feature_log_roll_num = 5;
    @ConfField
    public static int feature_log_roll_size_mb = 1024; // 1 GB in MB
    //============================== Plan Feature Extraction END ========================================//

    @ConfField(mutable = true,
            comment = "Enable the sql digest feature, building a parameterized digest for each sql in the query detail")
    public static boolean enable_sql_digest = false;

    @ConfField(mutable = true, comment = "explain level of query plan in query_detail API")
    public static String query_detail_explain_level = "COSTS";

    @ConfField(mutable = true, comment = "explain level of query plan")
    public static String query_explain_level = "NORMAL";

    /**
     * StarRocks-manager pull queries every 1 second
     * metrics calculate query latency every 15 second
     * do not set cacheTime lower than these time
     */
    @ConfField(mutable = true)
    public static long query_detail_cache_time_nanosecond = 30000000000L;

    /**
     * Min lag of routine load job to show in metrics
     * Only show the routine load job whose lag is larger than min_routine_load_lag_for_metrics
     */
    @ConfField(mutable = true)
    public static long min_routine_load_lag_for_metrics = 10000;

    /**
     * The heartbeat timeout of be/broker/fe.
     * the default is 5 seconds
     */
    @ConfField(mutable = true)
    public static int heartbeat_timeout_second = 5;

    /**
     * The heartbeat retry times of be/broker/fe.
     * the default is 3
     */
    @ConfField(mutable = true)
    public static int heartbeat_retry_times = 3;

    /**
     * set this to enable Transparent Data Encryption(TDE)
     * once set, should not be changed, or the data depending on this key cannot be read anymore
     */
    @ConfField(mutable = false, sensitive = true)
    public static String default_master_key = "";

    /**
     * Specifies KEK's rotation period. Default is 7 days.
     * Do not set this value too small, because all keys rotated are stored in FE meta forever
     */
    @ConfField(mutable = true)
    public static long key_rotation_days = 7;

    /**
     * shared_data: means run on cloud-native
     * shared_nothing: means run on local
     * hybrid: run on both, not production ready, should only be used in test environment now.
     */
    @ConfField
    public static String run_mode = "shared_nothing";

    /**
     * empty shard group clean threshold (by create time).
     */
    @ConfField(mutable = true, comment = "protection time for FE to clean unused tablet groups in shared-data mode," +
            " tablet groups created newer than this time period will not be cleaned.")
    public static long shard_group_clean_threshold_sec = 3600L;

    /**
     * fe sync with star mgr meta interval in seconds
     */
    @ConfField(mutable = true, comment = "The interval in seconds at which StarMgrMetaSyncer runs periodical" +
            " metadata synchronization between FE and StarMgr in a shared-data cluster.")
    public static long star_mgr_meta_sync_interval_sec = 600L;

    /**
     * Whether allows delete shard meta if failes to delete actual data.
     * In extreme cases, actual data deletion might fail or timeout,
     * and if shard meta is not deleted, the FE memory will grow,
     * eventually cause fe frequently Full GC
     */
    @ConfField(mutable = true)
    public static boolean meta_sync_force_delete_shard_meta = false;

    // ***********************************************************
    // * BEGIN: Cloud native meta server related configurations
    // ***********************************************************
    /**
     * Cloud native meta server rpc listen port
     */
    @ConfField
    public static int cloud_native_meta_port = 6090;
    /**
     * Whether volume can be created from conf. If it is enabled, a builtin storage volume may be created.
     */
    @ConfField
    public static boolean enable_load_volume_from_conf = false;

    /**
     * Whether to validate storage volume accessibility before CREATE/ALTER STORAGE VOLUME persists metadata.
     * Keep this enabled by default to fail fast on invalid credentials/endpoints
     */
    @ConfField(mutable = true)
    public static boolean enable_storage_volume_access_check = true;

    // remote storage related configuration
    @ConfField(comment = "storage type for cloud native table. Available options: " +
            "\"S3\", \"HDFS\", \"AZBLOB\", \"ADLS2\", \"GS\". case-insensitive")
    public static String cloud_native_storage_type = "S3";

    // HDFS storage configuration
    /**
     * cloud native storage: hdfs storage url
     */
    @ConfField
    public static String cloud_native_hdfs_url = "";

    // AWS S3 storage configuration
    @ConfField
    public static String aws_s3_path = "";
    @ConfField
    public static String aws_s3_region = "";
    @ConfField
    public static String aws_s3_endpoint = "";

    // AWS credential configuration
    @ConfField
    public static boolean aws_s3_use_aws_sdk_default_behavior = false;
    @ConfField
    public static boolean aws_s3_use_instance_profile = false;

    @ConfField(sensitive = true)
    public static String aws_s3_access_key = "";
    @ConfField(sensitive = true)
    public static String aws_s3_secret_key = "";

    @ConfField
    public static String aws_s3_iam_role_arn = "";
    @ConfField
    public static String aws_s3_external_id = "";

    // Enables or disables SSL connections to AWS services. Not support for now
    // @ConfField
    // public static String aws_s3_enable_ssl = "true";

    // azure blob
    @ConfField
    public static String azure_blob_endpoint = "";
    @ConfField
    public static String azure_blob_path = "";
    @ConfField(sensitive = true)
    public static String azure_blob_shared_key = "";
    @ConfField(sensitive = true)
    public static String azure_blob_sas_token = "";

    // azure adls2
    @ConfField
    public static String azure_adls2_endpoint = "";
    @ConfField
    public static String azure_adls2_path = "";
    @ConfField(sensitive = true)
    public static String azure_adls2_shared_key = "";
    @ConfField(sensitive = true)
    public static String azure_adls2_sas_token = "";
    @ConfField
    public static boolean azure_adls2_oauth2_use_managed_identity = false;
    @ConfField
    public static String azure_adls2_oauth2_tenant_id = "";
    @ConfField
    public static String azure_adls2_oauth2_client_id = "";
    @ConfField(sensitive = true)
    public static String azure_adls2_oauth2_client_secret = "";
    @ConfField(aliases = {"azure_adls2_oauth2_oauth2_client_endpoint"})
    public static String azure_adls2_oauth2_client_endpoint = "";

    @ConfField
    public static String azure_adls2_oauth2_token_file = "";

    // gcp gs
    @ConfField
    public static String gcp_gcs_endpoint = "";
    @ConfField
    public static String gcp_gcs_path = "";
    @ConfField
    public static String gcp_gcs_use_compute_engine_service_account = "true";
    @ConfField(sensitive = true)
    public static String gcp_gcs_service_account_email = "";
    @ConfField(sensitive = true)
    public static String gcp_gcs_service_account_private_key = "";
    @ConfField(sensitive = true)
    public static String gcp_gcs_service_account_private_key_id = "";
    @ConfField
    public static String gcp_gcs_impersonation_service_account = "";

    @ConfField(mutable = true)
    public static int starmgr_grpc_timeout_seconds = 5;

    @ConfField(mutable = true, comment = "Maximum number of threads that run the starmgr gRPC server handlers. "
            + "The pool keeps one thread per CPU core and starts more only while all of its threads are busy; "
            + "the extra threads exit after 60 seconds idle. Calls wait in a queue once this many threads are busy. "
            + "Valid values: 1 or more; fe.conf and ADMIN SET FRONTEND CONFIG reject a value of 0 or less.")
    public static int starmgr_grpc_server_max_worker_threads = 1024;

    @ConfField(mutable = false, comment = "Whether the shared-data gRPC channels in the FE, from StarMgr to the "
            + "compute nodes and from the StarOS client to StarMgr, go through the HTTP proxy that the JVM proxy "
            + "settings select, such as -Dhttps.proxyHost. These channels only connect cluster nodes, so by default "
            + "they ignore the JVM proxy and connect directly. Read once at FE startup: StarMgr and the StarOS client "
            + "build their channels at unrelated times, so a runtime change would reach some channels and not "
            + "others. Default: false")
    public static boolean starmgr_grpc_client_enable_http_proxy = false;

    @ConfField(mutable = true)
    public static int star_client_read_timeout_seconds = 15;

    @ConfField(mutable = true)
    public static int star_client_list_timeout_seconds = 30;

    @ConfField(mutable = true)
    public static int star_client_write_timeout_seconds = 30;

    @ConfField(mutable = true, comment = "Max number of shards in one StarMgr getShardInfo call when FE resolves the "
            + "compute nodes of many tablets at once (query planning, loads, vacuum, shard deletion). StarMgr holds "
            + "its shard lock while it builds the reply, which blocks StarMgr writes and journal replay, so a larger "
            + "batch blocks them for longer; values < 1 are treated as 1.")
    public static int star_client_get_shard_info_batch_size = 1024;

    // ***********************************************************
    // * END: of Cloud native meta server related configurations
    // ***********************************************************

    /**
     * Whether to use Azure Native SDK (FE java and BE c++) to access Azure Storage.
     * Default is true. If set to false, use Hadoop Azure.
     * Currently only supported for Azure Blob Storage in files() table function.
     */
    @ConfField(mutable = true)
    public static boolean azure_use_native_sdk = true;

    /**
     * Whether to use the native AWS S3 SDK to resolve glob paths in the files() table function for
     * S3 and S3-compatible object stores (s3/s3a/s3n/oss/cosn/ks3/obs/tos). Default is true. When true, the
     * longest literal prefix of a wildcard is pushed down to S3 ListObjectsV2 instead of listing the
     * whole parent prefix via Hadoop globStatus, which is much faster when the prefix holds many
     * objects but few match. Set to false to fall back to the Hadoop globStatus path.
     */
    @ConfField(mutable = true)
    public static boolean s3_use_native_sdk_for_glob = true;

    @ConfField(mutable = true)
    public static boolean enable_experimental_rowstore = false;

    @ConfField(comment = "Allow CREATE TABLE with native GEO columns on isolated test clusters.")
    public static boolean enable_experimental_geo_table = false;

    /**
     * Experimental. Plan JSON stream loads with partial_update_mode=flexible_row as flexible partial updates:
     * each row updates only the columns present in it and the omitted columns keep their current value.
     * Shared-data primary key tables only; the BE config of the same name must be enabled too. Enable it only
     * after every BE/CN of the cluster runs a version that supports it: a node that does not understand the
     * per-row column sets would apply such a load as a plain partial update and overwrite the omitted columns
     * with NULL.
     */
    @ConfField(mutable = true)
    public static boolean enable_flexible_partial_update = false;

    @ConfField(mutable = true)
    public static boolean enable_experimental_mv = true;

    /**
     * Whether to support colocate mv index in olap table sink, tablet sink will only send chunk once
     * if enabled to speed up the sync mv's transformation performance.
     */
    @ConfField(mutable = true)
    public static boolean enable_colocate_mv_index = true;

    /**
     * Each automatic partition will create a hidden partition, which is not displayed to the user by default.
     * Sometimes this display can be enabled to check problems.
     */
    @ConfField(mutable = true)
    public static boolean enable_display_shadow_partitions = false;

    @ConfField
    public static boolean enable_dict_optimize_routine_load = false;

    @ConfField(mutable = true)
    public static boolean enable_dict_optimize_stream_load = true;

    /**
     * If set to false, when the load is empty, success is returned.
     * Otherwise, `No rows were imported from upstream` is returned.
     */
    @ConfField(mutable = true)
    public static boolean empty_load_as_error = true;

    /**
     * after wait quorum_publish_wait_time_ms, will do quorum publish
     * In order to avoid unnecessary CLONE, we increase the timeout as much as possible
     */
    @ConfField(mutable = true, aliases = {"quorom_publish_wait_time_ms"})
    public static int quorum_publish_wait_time_ms = 5000;

    /**
     * FE journal queue size
     * Write log will fail if queue is full
     **/
    @ConfField(mutable = true)
    public static int metadata_journal_queue_size = 1000;

    /**
     * The maximum size(key+value) of journal entity to write as a batch
     * Increase this configuration if journal queue is always full
     * TODO: set default value
     **/
    @ConfField(mutable = true)
    public static int metadata_journal_max_batch_size_mb = 10;

    /**
     * The maximum number of journal entity to write as a batch
     * Increase this configuration if journal queue is always full
     * TODO: set default value
     **/
    @ConfField(mutable = true)
    public static int metadata_journal_max_batch_cnt = 100;

    /**
     * Endpoint for exporting Jaeger gRPC spans.
     * Empty string disables span export.
     * Default is empty string.
     */
    @ConfField
    public static String jaeger_grpc_endpoint = "";

    /**
     * Endpoint for exporting OpenTelemetry gRPC spans.
     * Empty string disables span export.
     * Default is empty string.
     */
    @ConfField
    public static String otlp_exporter_grpc_endpoint = "";

    @ConfField
    public static String lake_compaction_selector = "ScoreSelector";

    @ConfField
    public static String lake_compaction_sorter = "ScoreSorter";

    @ConfField(mutable = true)
    public static long lake_compaction_simple_selector_min_versions = 3;

    @ConfField(mutable = true)
    public static long lake_compaction_simple_selector_threshold_versions = 10;

    @ConfField(mutable = true)
    public static long lake_compaction_simple_selector_threshold_seconds = 300;

    @ConfField(mutable = true)
    public static double lake_compaction_score_selector_min_score = 10.0;

    @ConfField(mutable = true, comment = "-1 means calculate the value in an adaptive way. set this value to 0 " +
            "will disable compaction.")
    public static int lake_compaction_max_tasks = -1;

    @ConfField(mutable = true, comment = "Default max parallel compaction subtasks per tablet when not specified in " +
            "table properties. 0 means disable parallel compaction.")
    public static int lake_compaction_max_parallel_default = 5;

    @ConfField(mutable = true)
    public static int lake_compaction_history_size = 20;

    @ConfField(mutable = true, aliases = {"lake_min_compaction_interval_ms_on_success"})
    public static long lake_compaction_interval_ms_on_success = 10000;

    @ConfField(mutable = true, aliases = {"lake_min_compaction_interval_ms_on_failure"})
    public static long lake_compaction_interval_ms_on_failure = 60000;

    @ConfField(mutable = true)
    public static String lake_compaction_warehouse = "default_warehouse";

    @ConfField(mutable = true)
    public static String lake_background_warehouse = "default_warehouse";

    @ConfField(mutable = true)
    public static String lake_vector_index_build_warehouse = "default_warehouse";

    @ConfField(mutable = true, comment =
            "Delay (ms) before dispatching async vector index build for a tablet " +
                    "whose latest pending version is load-only (no pending compaction product). " +
                    "Within this window, if a new compaction arrives, its version is built " +
                    "together with the tail, avoiding wasted VI build on rowsets soon to be " +
                    "compacted. Compaction products are always dispatched immediately.")
    public static long lake_vi_build_load_tail_delay_ms = 5 * 60 * 1000L;

    @ConfField(mutable = true)
    public static int lake_warehouse_max_compute_replica = 3;

    @ConfField(mutable = true, comment = "time interval to check whether warehouse is idle")
    public static long warehouse_idle_check_interval_seconds = 60;

    @ConfField(mutable = true, comment = "True to start warehouse idle checker")
    public static boolean warehouse_idle_check_enable = false;

    // e.g. "tableId1;partitionId2"
    // both table id and partition id are supported
    @ConfField(mutable = true, comment = "disable table or partition compaction, format:'id1;id2'",
            aliases = {"lake_compaction_disable_tables"})
    public static String lake_compaction_disable_ids = "";

    @ConfField(mutable = true, acceptEmpty = true, comment = "Compaction admission mode: NORMAL ignores the allowlist; " +
            "ALLOWLIST only allows tables in lake_compaction_allow_table_ids.")
    public static String lake_compaction_admission_mode = "NORMAL";

    @ConfField(mutable = true, comment = "Table IDs allowed to compact in ALLOWLIST mode, format:'id1;id2'. " +
            "An empty string allows no tables. lake_compaction_disable_ids takes precedence.")
    public static String lake_compaction_allow_table_ids = "";

    @ConfField(mutable = true, comment = "partitions which can be vacuumed immediately, test only, format:'id1;id2'")
    public static String lake_vacuum_immediately_partition_ids = "";

    @ConfField(mutable = true, comment = "partitions whose incremental vacuum state should be force-reset, a "
            + "recovery escape hatch for a wedged propose/commit that never advances, format:'id1;id2'. Only "
            + "the serving leader honors it: ADMIN SET FRONTEND CONFIG broadcasts the value to every FE, and "
            + "a node discards whatever it inherited when it becomes leader, so a request must be re-issued "
            + "after a failover")
    public static String lake_vacuum_reset_partition_ids = "";

    @ConfField(mutable = true, comment = "the max number of threads for publishing version",
            aliases = {"lake_publish_version_max_threads"})
    public static int publish_version_max_threads = 512;

    @ConfField(mutable = true, comment = "Timeout (ms) of the publish version RPC of a shared-data transaction. " +
            "It bounds both how long FE waits for the compute node to answer and the deadline the compute node " +
            "applies to the publish task itself. Raise it when publishing a large batch of tablets legitimately " +
            "takes longer than the default.")
    public static int lake_publish_version_timeout_ms = 60000;

    @ConfField(mutable = true, comment = "the max number of threads for lake table delete txnLog when enable batch publish")
    public static int lake_publish_delete_txnlog_max_threads = 16;

    @ConfField(mutable = true, comment = "Threshold (ms) above which publishPartition logs a per-phase breakdown " +
            "(executor_queue + db_lock_wait + fe_prep + rpc) at WARN level. Lower to capture sub-second jitter " +
            "during latency investigations; raise to silence routine slow-but-acceptable publishes.")
    public static long slow_publish_partition_log_threshold_ms = 3000;

    @ConfField(mutable = true, comment =
            "Whether to enable ADMIN SKIP COMMITTED TRANSACTION. When false, the admin SQL is " +
                    "rejected with an error. Default is false to prevent accidental data loss. " +
                    "Only enable when an operator needs to unblock a stuck-publish transaction. " +
                    "Only supported on lake tables with file_bundling=true.")
    public static boolean enable_admin_skip_committed_txn = false;

    @ConfField(mutable = false, comment = "whether allow using publish thread pool for shared-nothing")
    public static boolean shared_nothing_publish_use_thread_pool = false;

    @ConfField(mutable = true, comment =
            "Consider balancing between workers during tablet migration in shared data mode. Default: true")
    public static boolean lake_enable_balance_tablets_between_workers = true;

    @ConfField(mutable = true, comment =
            "Threshold of considering the balancing between workers in shared-data mode, The imbalance factor is " +
                    "calculated as f = (MAX(tablets) - MIN(tablets)) / AVERAGE(tablets), " +
                    "if f > lake_balance_tablets_threshold, balancing will be triggered. Default: 0.15")
    public static double lake_balance_tablets_threshold = 0.15;

    @ConfField(mutable = true, comment =
            "Whether the tablet scheduler estimates a large colocate group's replica distribution " +
                    "from a random sample of its tablets instead of scanning every tablet, which " +
                    "markedly cuts the per-schedule cost in shared-data clusters. Default: true")
    public static boolean lake_scheduler_enable_colocate_group_sample = true;

    @ConfField(mutable = true, comment =
            "A colocate group is sampled only when it holds more than this many tablets. Takes " +
                    "effect only when lake_scheduler_enable_colocate_group_sample is true. " +
                    "Default: 256")
    public static int lake_scheduler_colocate_group_sample_threshold = 256;

    @ConfField(mutable = true, comment =
            "Number of tablets sampled when a colocate group exceeds " +
                    "lake_scheduler_colocate_group_sample_threshold. Larger values reduce the " +
                    "sampling error at a higher scan cost. Default: 128")
    public static int lake_scheduler_colocate_group_sample_size = 128;

    @ConfField(mutable = true, comment =
            "Density guard for colocate group sampling: if more than this percentage of the sampled " +
                    "tablets hold no replica on a candidate compute node, the group is too sparsely " +
                    "placed for the sample to be representative, so the scheduler discards it and " +
                    "falls back to a full scan. Lower is more conservative. Default: 40")
    public static int lake_scheduler_colocate_group_sample_empty_fallback_percent = 40;

    @ConfField(mutable = true, comment =
            "Whether StarMgr journals a replica-only shard change as a replica delta instead of a full " +
                    "shard snapshot. Enable only once every FE in the cluster runs a build that carries " +
                    "this item, otherwise an older FE silently skips all replica updates. Default: false")
    public static boolean lake_enable_incremental_shard_replica_journal = false;

    @ConfField(mutable = false, comment =
            "Whether StarMgr maintains a compute node -> shards reverse index, so that per-node shard " +
                    "lookups cost the node's own fan-out instead of a full shard-map scan. Read once at " +
                    "FE startup. Default: false")
    public static boolean lake_enable_worker_shard_reverse_index = false;

    @ConfField(mutable = true, comment =
            "How long a shared-data online rewrite keeps retrying one partition's rewrite INSERT after " +
                    "it fails, before cancelling the whole job. An online rewrite - a range sort-key " +
                    "schema change, a range rollup, or a materialized view sort-key rewrite - rebuilds " +
                    "data one partition per alter-scheduler tick, so a compute node restarting or " +
                    "crashing mid-INSERT fails that one partition; retrying lets the job resume it " +
                    "instead of discarding every partition it has already rewritten. Should exceed the " +
                    "time a node takes to come back, and stays far below alter_table_timeout_second " +
                    "because compaction on the table is deferred for as long as the rewrite runs. It " +
                    "is spent only by that partition's own failed attempts, each charged for how long " +
                    "it ran plus one alter_scheduler_interval_millisecond, so waiting on a different " +
                    "partition does not consume it. A partition always gets at least one retry, even " +
                    "when that attempt alone costs more than the window. Set to 0 to cancel the job on " +
                    "the first failure. " +
                    "Default: 600")
    public static int lake_online_rewrite_partition_retry_timeout_second = 600;

    /**
     * Default lake compaction txn timeout
     */
    @ConfField(mutable = true)
    public static int lake_compaction_default_timeout_second = 86400; // 1 day

    @ConfField(mutable = true)
    public static boolean lake_compaction_allow_partial_success = true;

    @ConfField(mutable = true, comment = "the max number of previous version files to keep")
    public static int lake_autovacuum_max_previous_versions = 0;

    @ConfField(mutable = true, comment = "how many partitions can autovacuum be executed simultaneously at most")
    public static int lake_autovacuum_parallel_partitions = 8;

    @ConfField(comment = "how many partitions can fullvacuum execute simultaneously at most")
    public static int lake_fullvacuum_parallel_partitions = 16;

    @ConfField(mutable = true, comment = "the minimum delay between autovacuum runs on any given partition")
    public static long lake_autovacuum_partition_naptime_seconds = 180;

    @ConfField(mutable = true, comment =
            "History versions within this time range will not be deleted by auto vacuum.\n" +
                    "REMINDER: Set this to a value longer than the maximum possible execution time of queries," +
                    " to avoid deletion of versions still being accessed.\n" +
                    "NOTE: Increasing this value may increase the space usage of the remote storage system.")
    public static long lake_autovacuum_grace_period_minutes = 30;

    @ConfField(mutable = true, comment =
            "time threshold in hours, if a partition has not been updated for longer than this " +
                    "threshold, auto vacuum operations will no longer be triggered for that partition.\n" +
                    "Only takes effect for tables in clusters with run_mode=shared_data.\n")
    public static long lake_autovacuum_stale_partition_threshold = 12;

    @ConfField(mutable = true, comment =
            "Determine whether a vacuum operation needs to be initiated based on the vacuum version.\n")
    public static boolean lake_autovacuum_detect_vaccumed_version = true;

    @ConfField(mutable = true, comment =
            "Per-round work cap for the incremental (bounded, resumable) shared-data auto vacuum: the most " +
                    "metadata versions one AutoVacuum round may commit and propose for a partition. The " +
                    "incremental protocol is always on and cannot be disabled -- the legacy one-shot path " +
                    "cannot safely resume after it (it would stop at the chain holes a bounded round leaves " +
                    "and miss garbage below them), so there is no fall-back. This value only bounds how much " +
                    "each round does, so a large backlog drains across many rounds instead of timing out one " +
                    "RPC. Default 500. Values below 100 are clamped up to 100 (a smaller per-round budget " +
                    "would need too many rounds to drain a backlog). Does not change tablet-to-node routing.")
    public static long lake_autovacuum_max_versions_per_round = 500;

    @ConfField(mutable = true, comment = "the minimum delay between full vacuum runs on any given partition")
    public static long lake_fullvacuum_partition_naptime_seconds = 3600L * 24L;

    @ConfField(mutable = true, comment = "metadata expired time from full vacuum begin running")
    public static long lake_fullvacuum_meta_expired_seconds = 3600L * 24L * 2L;

    @ConfField(mutable = true, comment = "Whether to enable full vacuum daemon")
    public static boolean lake_enable_fullvacuum = false;

    @ConfField(mutable = true, comment =
            "Whether enable throttling ingestion speed when compaction score exceeds the threshold.\n" +
                    "Only takes effect for tables in clusters with run_mode=shared_data.")
    public static boolean lake_enable_ingest_slowdown = true;

    @ConfField(mutable = true, comment =
            "Compaction score threshold above which ingestion speed slowdown is applied.\n" +
                    "NOTE: The actual effective value is the max of the configured value and " +
                    "'lake_compaction_score_selector_min_score'.")
    public static long lake_ingest_slowdown_threshold = 100;

    @ConfField(mutable = true, comment =
            "Ratio to reduce ingestion speed for each point of compaction score over the threshold.\n" +
                    "E.g. 0.05 ratio, 10min normal ingestion, exceed threshold by:\n" +
                    " - 1 point -> Delay by 0.05 (30secs)\n" +
                    " - 5 points -> Delay by 0.25 (2.5mins)")
    public static double lake_ingest_slowdown_ratio = 0.1;

    @ConfField(mutable = true, comment =
            "The upper limit for compaction score, only takes effect when lake_enable_ingest_slowdown=true.\n" +
                    "When the compaction score exceeds this value, ingestion will be rejected.\n" +
                    "A value of 0 represents no limit.")
    public static long lake_compaction_score_upper_bound = 2000;

    /**
     * The maximum number of versions per batch when fetching tablet metadata during lake tablet repair.
     * The batch size starts from 5 and doubles each iteration until reaching this maximum.
     * Larger batch sizes allow the BE-side file existence cache to deduplicate more
     * object storage accesses across versions.
     * If set to a value less than 5, it will be clamped to 5 at runtime.
     */
    @ConfField(mutable = true)
    public static long lake_repair_metadata_fetch_max_version_batch_size = 160L;

    @ConfField(mutable = true)
    public static boolean enable_new_publish_mechanism = false;

    @ConfField(mutable = true)
    public static boolean enable_sync_publish = true;

    /**
     * Normally FE will quit when replaying a bad journal. This configuration provides a bypass mechanism.
     * If this was set to a positive value, FE will skip the corresponding bad journals before it quits.
     * e.g. 495501,495503
     */
    @ConfField
    public static String metadata_journal_skip_bad_journal_ids = "";

    /**
     * Set this configuration to true to ignore specific operation (with IgnorableOnReplayFailed annotation) replay failures.
     */
    @ConfField
    public static boolean metadata_journal_ignore_replay_failure = true;

    /**
     * In this mode, system will start some damon to recover metadata (Currently only partition version is supported)
     * and any kind of loads will be rejected.
     */
    @ConfField
    public static boolean metadata_enable_recovery_mode = false;

    /**
     * Whether ignore unknown log id
     * when FE rolls back to low version, there may be log id that low version FE can not recognise
     * if set to true, FE will ignore those ids
     * or FE will exit
     */
    @ConfField(mutable = true, aliases = {"ignore_unknown_log_id"})
    public static boolean metadata_ignore_unknown_operation_type = false;

    /**
     * Whether ignore unknown subtype
     * when FE rolls back to low version, there may be classes recorded in meta FE can not recognise
     * if set to true, FE will ignore the unknown subtype
     * or FE will exit
     */
    @ConfField
    public static boolean metadata_ignore_unknown_subtype = false;

    /**
     * Whether to accept a checkpoint image that fails its checksum check (the bytes do not match the checksum,
     * or a v2 image has none): when it is downloaded from another FE, and when it is loaded at startup.
     * Each such image is then logged as a warning instead of being refused. Only for recovery, when the check
     * itself is wrong: while it is true, an image damaged on one FE's disk can reach and be loaded by others.
     */
    @ConfField(mutable = true)
    public static boolean metadata_ignore_image_checksum_error = false;

    /**
     * Number of profile infos reserved by `ProfileManager` for recently executed query.
     * Default value: 500
     */
    @ConfField(mutable = true)
    public static int profile_info_reserved_num = 500;

    /**
     * Upper bound, in bytes, of the off-heap buffers FE keeps for compressing query profiles and other payloads.
     * Compressing between off-heap buffers keeps java.util.zip out of JNI critical sections, which otherwise hold
     * the JVM's GC locker and can make allocations fail with a false OutOfMemoryError. A request that does not fit
     * within this bound is compressed on-heap as before. Set to 0 to turn off-heap compression off: everything is then
     * compressed on-heap, in short chunks, and buffers already allocated are dropped as they are returned.
     */
    @ConfField(mutable = true)
    public static long offheap_deflate_buffer_pool_max_bytes = 128L * 1024 * 1024;

    /**
     * Deprecated
     * Number of stream load profile infos reserved by `ProfileManager` for recently executed stream load and routine load task.
     * Default value: 500
     */
    @ConfField(mutable = true, comment = "Deprecated")
    public static int load_profile_info_reserved_num = 500;

    /**
     * format of profile infos reserved by `ProfileManager` for recently executed query.
     * Default value: "default"
     */
    @ConfField(mutable = true)
    public static String profile_info_format = "default";

    /**
     * When enabled, load profiles (stream load, routine load, broker load, merge commit, etc.) are
     * additionally written to the profile log (fe.profile.log) when pushed to `ProfileManager`, as a
     * single-line JSON record in the same format as the query profile log. This makes load profiles
     * recoverable from the log even after they are evicted from `ProfileManager`
     * due to `profile_info_reserved_num`. The profile log is used rather than fe.log because its JSON
     * layout caps strings at `sys_log_json_profile_max_string_length` instead of the much smaller
     * `sys_log_json_max_string_length`, so large profiles are not truncated. Only profiles with
     * QUERY_TYPE = "Load" are printed; query profiles are not affected.
     * Default value: false
     */
    @ConfField(mutable = true)
    public static boolean enable_print_load_profile_to_log = false;

    /**
     * When the session variable `enable_profile` is set to `false` and `big_query_profile_threshold` is set to 0,
     * the amount of time taken by a load exceeds the default_big_load_profile_threshold_second,
     * a profile is generated for that load.
     */
    @ConfField(mutable = true)
    public static long default_big_load_profile_threshold_second = 300;

    /**
     * Max number of roles that can be granted to user including all direct roles and all parent roles
     * Used in new RBAC framework after 3.0 released
     **/
    @ConfField(mutable = true)
    public static int privilege_max_total_roles_per_user = 64;

    /**
     * Max role inheritance depth allowed. To avoid bad performance when merging privileges.
     **/
    @ConfField(mutable = true)
    public static int privilege_max_role_depth = 16;

    /**
     * ignore invalid privilege & authentication when upgraded to new RBAC privilege framework in 3.0
     */
    @ConfField(mutable = true)
    public static boolean ignore_invalid_privilege_authentications = false;

    /**
     * the keystore file path
     */
    @ConfField
    public static String ssl_keystore_location = "";

    /**
     * the keystore type. Empty means auto detection.
     */
    @ConfField
    public static String ssl_keystore_type = "";

    /**
     * the keystore security provider
     */
    @ConfField
    public static String ssl_keystore_provider = "";

    /**
     * the password of keystore file
     */
    @ConfField(sensitive = true)
    public static String ssl_keystore_password = "";

    /**
     * the password of private key
     */
    @ConfField(sensitive = true)
    public static String ssl_key_password = "";

    /**
     * the truststore file path
     */
    @ConfField
    public static String ssl_truststore_location = "";

    /**
     * the truststore type. Empty means auto detection.
     */
    @ConfField
    public static String ssl_truststore_type = "";

    /**
     * the truststore security provider
     */
    @ConfField
    public static String ssl_truststore_provider = "";

    /**
     * the password of truststore file
     */
    @ConfField(sensitive = true)
    public static String ssl_truststore_password = "";

    /**
     * the security provider class for SSL keystore and truststore
     */
    @ConfField
    public static String ssl_security_provider_class = "";

    /**
     * the security provider name for SSL keystore and truststore
     */
    @ConfField
    public static String ssl_security_provider_name = "";

    /**
     * the security provider jar path for SSL keystore and truststore
     */
    @ConfField
    public static String ssl_security_provider_path = "";

    /**
     * Allow only secure transport from clients
     **/
    @ConfField
    public static boolean ssl_force_secure_transport = false;

    /**
     * Comma-separated key exchange groups that the FE MySQL and HTTPS listeners accept, such as
     * secp384r1,secp521r1. Empty keeps the JDK defaults. The list takes the groups that the JVM enables, except
     * the finite field (ffdhe) groups: a list also refuses DHE, because the JDK TLS cannot limit DHE to selected
     * groups.
     * Static: the FE checks the list against the server certificate when it builds the TLS context at startup;
     * a runtime change would skip that check.
     */
    @ConfField(comment = "Comma-separated key exchange groups that the FE MySQL and HTTPS listeners accept, " +
            "such as secp384r1,secp521r1. Empty keeps the JDK defaults. Groups that the JVM enables, " +
            "except ffdhe groups; a list also refuses DHE.")
    public static String ssl_named_groups = "";

    /**
     * ignore check db status when show proc '/catalog/catalog_name'
     */
    @ConfField(mutable = true)
    public static boolean enable_check_db_state = true;

    @ConfField
    public static long binlog_ttl_second = 60 * 30; // 30min

    @ConfField
    public static long binlog_max_size = Long.MAX_VALUE; // no limit

    @ConfField
    public static double flat_json_null_factor = 0.3;

    @ConfField public static double flat_json_sparsity_factory = 0.3;

    @ConfField
    public static int flat_json_column_max = 100;

    /**
     * Enable check if the cluster is under safe mode or not
     **/
    @ConfField(mutable = true)
    public static boolean enable_safe_mode = false;

    /**
     * The safe mode checker thread work interval
     */
    @ConfField(mutable = true)
    public static long safe_mode_checker_interval_sec = 5;

    /**
     * Enable auto create tablet when creating table and add partition
     **/
    @ConfField(mutable = true)
    public static boolean enable_auto_tablet_distribution = true;

    /**
     * default size of minimum cache size of auto increment id allocation
     **/
    @ConfField(mutable = true)
    public static int auto_increment_cache_size = 100000;

    /**
     * Enable the experimental temporary table feature
     */
    @ConfField(mutable = true)
    public static boolean enable_experimental_temporary_table = true;

    /**
     * Enable pre-resolution of external tables (JDBC, Iceberg, etc.) before acquiring internal table locks.
     * This avoids holding meta lock while fetching external metadata via RPC.
     * Set to false to fallback to the original behavior if issues occur.
     */
    @ConfField(mutable = true)
    public static boolean enable_experimental_external_table_preparse = true;

    @ConfField(mutable = true)
    public static long max_per_node_grep_log_limit = 500000;

    @ConfField
    public static boolean enable_execute_script_on_frontend = true;

    /**
     * Enable groovy server for debugging
     */
    @ConfField
    public static boolean enable_groovy_debug_server = false;

    @ConfField(mutable = true)
    public static short default_replication_num = 3;

    /**
     * The default scheduler interval for alter jobs.
     */
    @ConfField(mutable = true)
    public static int alter_scheduler_interval_millisecond = 10000;

    /**
     * The default scheduler interval for routine loads.
     */
    @ConfField(mutable = true)
    public static int routine_load_scheduler_interval_millisecond = 10000;

    /**
     * Only when the stream/routine load time exceeds this value,
     * the profile will be put into the profileManager
     */
    @ConfField(mutable = true, aliases = {"stream_load_profile_collect_second"})
    public static long stream_load_profile_collect_threshold_second = 0;

    /**
     * The interval of collecting load profile through table granularity
     */
    @ConfField(mutable = true)
    public static long load_profile_collect_interval_second = 0;

    /**
     * If set to <= 0, means that no limitation.
     */
    @ConfField(mutable = true)
    public static int max_upload_task_per_be = 0;

    /**
     * If set to <= 0, means that no limitation.
     */
    @ConfField(mutable = true)
    public static int max_download_task_per_be = 0;

    /*
     * Using persistent index in primary key table by default when creating table.
     */
    @ConfField(mutable = true)
    public static boolean enable_persistent_index_by_default = true;

    /*
     * Using cloud native persistent index in primary key table by default when creating table.
     */
    @ConfField(mutable = true)
    public static boolean enable_cloud_native_persistent_index_by_default = true;

    /**
     * Whether to enable light-weight tablet creation by default for newly created cloud native tables.
     * When enabled, DDL operations skip CreateReplicaTask and no version 1 metadata is written to
     * object storage during tablet creation. The initial metadata is fetched from FE on demand.
     */
    @ConfField(mutable = true)
    public static boolean lake_enable_light_weight_tablet_creation = false;

    /**
     * timeout for external table commit
     */
    @ConfField(mutable = true)
    public static int external_table_commit_timeout_ms = 10000; // 10s

    @ConfField(mutable = true)
    public static boolean enable_fast_schema_evolution = true;

    @ConfField(mutable = true)
    public static boolean enable_fast_schema_evolution_in_share_data_mode = true;

    @ConfField(mutable = true)
    public static boolean enable_file_bundling = true;

    @ConfField(mutable = true)
    public static int pipe_listener_interval_millis = 1000;
    @ConfField(mutable = true)
    public static int pipe_scheduler_interval_millis = 1000;
    @ConfField(mutable = true, comment = "default poll interval of pipe")
    public static int pipe_default_poll_interval_s = 60 * 5;
    @ConfField(mutable = true, comment = "A pipe changes to ERROR and stops loading when more than this many " +
            "task executions fail in a row. Retries of a failed task count as executions. A task that loads " +
            "successfully, ALTER PIPE RESUME, and ALTER PIPE RETRY reset the count.")
    public static int pipe_max_consecutive_failed_task_executions = 5;

    @ConfField(mutable = true)
    public static long mv_active_checker_interval_seconds = 60;

    /**
     * Whether enable to active inactive materialized views automatically by the daemon thread or not.
     */
    @ConfField(mutable = true)
    public static boolean enable_mv_automatic_active_check = true;
    @ConfField(mutable = true, comment = "Whether to inactivate the materialized views on a base table or view when its " +
            "schema or definition changes or it is dropped. Renaming or swapping a base table, or renaming a base " +
            "materialized view, always inactivates them")
    public static boolean enable_mv_automatic_inactive_by_base_table_changes = true;

    @ConfField(mutable = true, comment = "The max retry times for base table change when refreshing materialized view")
    public static int max_mv_check_base_table_change_retry_times = 10;

    @ConfField(mutable = true, comment = "The max retry times for materialized view refresh retry times when failed")
    public static int max_mv_refresh_failure_retry_times = 1;

    @ConfField(mutable = true, comment = "The max retry times when materialized view refresh try lock " +
            "timeout failed")
    public static int max_mv_refresh_try_lock_failure_retry_times = 3;

    @ConfField(mutable = true, comment = "The default try lock timeout for mv refresh to try base table/mv dbs' lock")
    public static int mv_refresh_try_lock_timeout_ms = 30 * 1000;

    @ConfField(mutable = true, comment = "How long an incremental refresh waits for the materialized view's " +
            "committed transactions to become visible before it reads the view. The refresh fails when they " +
            "are still not visible by then, and the next refresh tries again")
    public static long mv_incremental_refresh_wait_visible_timeout_ms = 300 * 1000L;

    @ConfField(mutable = true, comment = "materialized view can refresh at most 64 partition at a time")
    public static int mv_max_partitions_num_per_refresh = 64;

    @ConfField(mutable = true, comment = "materialized view can refresh at most 100_000_000 rows of data at a time")
    public static long mv_max_rows_per_refresh = 100_000_000L;

    @ConfField(mutable = true, comment = "materialized view can refresh at most 20GB of data at a time")
    public static long mv_max_bytes_per_refresh = 21474836480L;

    @ConfField(mutable = true, comment = "Whether enable to refresh materialized view in sync mode mergeable or not")
    public static boolean enable_mv_refresh_sync_refresh_mergeable = false;

    @ConfField(mutable = true, comment = "Whether enable profile in refreshing materialized view or not by default")
    public static boolean enable_mv_refresh_collect_profile = false;

    @ConfField(mutable = true, comment = "Whether enable adding extra materialized view name logging for better debug")
    public static boolean enable_mv_refresh_extra_prefix_logging = true;

    @ConfField(mutable = true, comment = "The max length for mv task run extra message's values(set/map) to avoid " +
            "occupying too much meta memory")
    public static int max_mv_task_run_meta_message_values_length = 8;

    @ConfField(mutable = true, comment = "Whether enable to use list partition rather than range partition for " +
            "all external table partition types")
    public static boolean enable_mv_list_partition_for_external_table = false;

    /**
     * The refresh partition number when refreshing materialized view at once by default.
     */
    @ConfField(mutable = true)
    public static int default_mv_partition_refresh_number = 1;

    @ConfField(mutable = true, comment = "The default refresh strategy for materialized view partition refresh, " +
            "adaptive by default")
    public static String default_mv_partition_refresh_strategy = "adaptive";

    @ConfField(mutable = true, comment = "Deprecated and has no effect: a materialized view created without "
            + "the refresh_mode property is always PCT")
    public static String default_mv_refresh_mode = "pct";

    @ConfField(mutable = true, comment = "Check the schema of materialized view's base table strictly or not")
    public static boolean enable_active_materialized_view_schema_strict_check = false;

    @ConfField(mutable = true, comment = "MV fast schema evolution (FSE) mode. Values: " +
            "strict (default) - only allow when isSupportFastSchemaEvolutionInDanger, clear partition entries; " +
            "force - allow FSE even when isSupportFastSchemaEvolutionInDanger is false, clear partition entries; " +
            "force_no_clear - allow FSE even when isSupportFastSchemaEvolutionInDanger is false, do not clear.")
    public static String mv_fast_schema_change_mode = "strict";

    @ConfField(mutable = true,
            comment = "The default behavior of whether REFRESH IMMEDIATE or not, " +
                    "which would refresh the materialized view after creating")
    public static boolean default_mv_refresh_immediate = true;

    @ConfField(mutable = true, comment = "Whether enable to cache mv query context or not")
    public static boolean enable_mv_query_context_cache = true;

    @ConfField(mutable = true, comment = "Whether enable to cache mv global context or not which its lifecycle is " +
            "as the same with the mv")
    public static boolean enable_mv_global_context_cache = true;

    @ConfField(mutable = true, comment = "Max materialized view global context cache size during one mv's lifecycle.")
    public static long mv_global_context_cache_max_size = 5000;

    @ConfField(mutable = true, comment = "Mv refresh fails if there is filtered data, true by default")
    public static boolean mv_refresh_fail_on_filter_data = true;

    @ConfField(mutable = true, comment = "The default timeout for planner optimize when refresh materialized view, 30s by " +
            "default")
    public static int mv_refresh_default_planner_optimize_timeout = 30000; // 30s

    @ConfField(mutable = true, comment = "Whether enable to rewrite query in mv refresh or not so it can use " +
            "query the rewritten mv directly rather than original base table to improve query performance.")
    public static boolean enable_mv_refresh_query_rewrite = false;

    @ConfField(mutable = true, comment = "Whether do reload flag check after FE's image loaded." +
            " If one base mv has done reload, no need to do it again while other mv that related to it is reloading ")
    public static boolean enable_mv_post_image_reload_cache = true;

    @ConfField(mutable = true, comment = "The timeout for waiting async mv reload done, 3 min by default")
    public static int mv_async_reload_wait_timeout_second = 3 * 60; // 3 min

    /**
     * Whether analyze the mv after refresh in async mode.
     */
    @ConfField(mutable = true)
    public static boolean mv_auto_analyze_async = true;

    /**
     * Creator-based: record the creator(user) of MV, refresh the MV with same user
     * Root-based: always use the ROOT to refresh the MV
     */
    @ConfField(mutable = true, comment = "Whether to use the creator-based authorization or root for MV refresh")
    public static boolean mv_use_creator_based_authorization = true;

    /**
     * To prevent the external catalog from displaying too many entries in the grantsTo system table,
     * you can use this variable to ignore the entries in the external catalog
     */
    @ConfField(mutable = true)
    public static boolean enable_show_external_catalog_privilege = true;

    /**
     * Whether information_schema.tables for external catalogs is allowed to
     * access external metadata service to get full metadata.
     */
    @ConfField(mutable = true)
    public static boolean enable_external_catalog_information_schema_tables_access_full_metadata = false;

    /**
     * Loading or compaction must be stopped for primary_key_disk_schedule_time
     * seconds before it can be scheduled
     */
    @ConfField(mutable = true)
    public static int primary_key_disk_schedule_time = 3600; // 1h

    @ConfField(mutable = true)
    public static String access_control = "native";

    /**
     * Whether to use the unix group as the ranger authentication group
     */
    @ConfField(mutable = true)
    public static boolean ranger_user_ugi = false;

    /**
     * Default for the catalog property `ranger.plugin.hive.catalog_prefix.enabled` on external catalogs
     * that use a Ranger hive service (`ranger.plugin.hive.service.name`). When true, the `database`
     * resource sent to Ranger is `<catalog><ranger_hive_catalog_prefix_separator><schema>` instead of
     * the bare schema name, so catalogs sharing one Ranger service do not collide on same-named schemas.
     * A catalog-level property, when set, overrides this value.
     */
    @ConfField(mutable = true, comment = "Default of catalog property ranger.plugin.hive.catalog_prefix.enabled: " +
            "prefix the Ranger hive `database` resource with the catalog name")
    public static boolean ranger_hive_catalog_prefix_enabled = false;

    /**
     * Separator between catalog name and schema name when ranger_hive_catalog_prefix_enabled applies.
     * Must be identical for every catalog that shares one Ranger service, hence global only.
     */
    @ConfField(mutable = true, comment = "Separator between catalog and schema in the Ranger hive `database` " +
            "resource when the catalog prefix is enabled")
    public static String ranger_hive_catalog_prefix_separator = "_";

    @ConfField(mutable = true)
    public static int catalog_metadata_cache_size = 500;

    /**
     * mv plan cache expire interval in seconds
     */
    @Deprecated
    @ConfField(mutable = true)
    public static long mv_plan_cache_expire_interval_sec = 24L * 60L * 60L;

    @Deprecated
    @ConfField(mutable = true, comment = "The default thread pool size of mv plan cache")
    public static int mv_plan_cache_thread_pool_size = 8;

    /**
     * mv plan cache expire interval in seconds
     */
    @ConfField(mutable = true)
    public static long mv_plan_cache_max_size = 1000;

    @ConfField(mutable = true, comment = "Max materialized view rewrite cache size during one query's lifecycle " +
            "so can avoid repeating compute to reduce optimizer time in materialized view rewrite, " +
            "but may occupy some extra FE's memory. It's well-done when there are many relative " +
            "materialized views(>10) or query is complex(multi table joins).")
    public static long mv_query_context_cache_max_size = 1000;

    @ConfField(mutable = true)
    public static boolean enable_materialized_view_concurrent_prepare = true;

    /**
     * Force refresh materialized view regardless of whether base tables have changed or not.
     * This is useful for external tables where MV cannot accurately detect changes.
     * Use a bitmap to control which partition types are affected:
     * - 0: disabled (default), keep current behavior
     * - 1: force refresh non-partitioned MV
     * - 2: force refresh range partitioned MV
     * - 4: force refresh list partitioned MV
     * Combine values (e.g., 7 = 1+2+4) to force refresh multiple types.
     */
    @ConfField(mutable = true, comment = "Force refresh MV regardless of base table changes. " +
            "0: disabled (default), 1: non-partitioned, 2: range partitioned, 4: list partitioned. " +
            "Combine values for multiple types. Does not apply to a materialized view whose "
            + "refresh_mode is INCREMENTAL, which is maintained from base table changes by definition.")
    public static int mv_refresh_force_partition_type = 0;

    /**
     * Checking the connectivity of port opened by FE,
     * mainly used for checking edit log port currently.
     */
    @ConfField(mutable = true)
    public static long port_connectivity_check_interval_sec = 60;

    @ConfField(mutable = true)
    public static long port_connectivity_check_retry_times = 3;

    @ConfField(mutable = true)
    public static int port_connectivity_check_timeout_ms = 10000;

    // This limit limits the maximum size of json file to load.
    @ConfField(mutable = true)
    public static long json_file_size_limit = 4294967296L;

    @ConfField(mutable = true)
    public static boolean allow_system_reserved_names = false;

    /**
     * Number of Hash of Lock Table
     */
    @ConfField
    public static int lock_manager_lock_table_num = 256;

    /**
     * Whether to enable deadlock unlocking operation.
     * It is turned off by default and only deadlock detection is performed.
     * If turned on, LockManager will try to relieve the deadlock by killing the victim.
     */
    @ConfField(mutable = true)
    public static boolean lock_manager_enable_resolve_deadlock = false;

    @ConfField(mutable = true)
    public static long routine_load_unstable_threshold_second = 3600;
    /**
     * dictionary cache refresh task thread pool size
     */
    @ConfField(mutable = true)
    public static int refresh_dictionary_cache_thread_num = 2;

    /*
     * Replication config
     */
    @ConfField
    public static int replication_interval_ms = 100;
    @ConfField(mutable = true)
    public static int replication_max_parallel_table_count = 100; // 100
    @ConfField(mutable = true)
    public static int replication_max_parallel_replica_count = 10240; // 10240
    @ConfField(mutable = true)
    public static int replication_max_parallel_data_size_mb = 1048576; // 1T
    @ConfField(mutable = true)
    public static int replication_transaction_timeout_sec = 24 * 60 * 60; // 24hour
    @ConfField(mutable = true)
    public static boolean enable_legacy_compatibility_for_replication = false;

    @ConfField(mutable = true)
    public static boolean jdbc_meta_default_cache_enable = false;

    @ConfField(mutable = true)
    public static long jdbc_meta_default_cache_expire_sec = 600L;

    @ConfField(mutable = true)
    public static long jdbc_row_count_cache_refresh_sec = 600L;

    @ConfField(mutable = true)
    public static long jdbc_row_count_cache_expire_sec = 1200L;

    @ConfField(mutable = true)
    public static long jdbc_row_count_cache_max_size = 10000L;

    // the retention time for host disconnection events
    @ConfField(mutable = true)
    public static long black_host_history_sec = 2 * 60; // 2min

    // limit for the number of host disconnections in the last {black_host_history_sec} seconds
    @ConfField(mutable = true)
    public static long black_host_connect_failures_within_time = 5;

    @ConfField(mutable = true, comment = "The minimal time in milliseconds for the node to stay in the blocklist")
    public static long black_host_penalty_min_ms = 500; // 500ms

    @ConfField(mutable = false)
    public static int jdbc_connection_pool_size = 8;

    @ConfField(mutable = false)
    public static int jdbc_minimum_idle_connections = 1;

    @ConfField(mutable = false)
    public static int jdbc_connection_idle_timeout_ms = 600000;

    @ConfField(mutable = false, comment = "Timeout in milliseconds for HikariCP to acquire a connection from the pool")
    public static long jdbc_connection_timeout_ms = 10000L;

    @ConfField(mutable = true, comment = "Timeout in milliseconds for JDBC statement query execution")
    public static long jdbc_query_timeout_ms = 30000L;

    @ConfField(mutable = true, comment = "Timeout in milliseconds for JDBC network operations (socket read)")
    public static long jdbc_network_timeout_ms = 30000L;

    @ConfField(mutable = false, comment = "Maximum lifetime of a connection in the JDBC connection pool (ms). "
            + "Connections are recycled before this timeout to prevent stale connections. "
            + "Should be shorter than the external database's connection timeout. "
            + "Minimum allowed value is 30000 (30 seconds). Default: 300000 (5 minutes)")
    public static long jdbc_connection_max_lifetime_ms = 300000L;

    @ConfField(mutable = false, comment = "Keepalive interval for idle JDBC connections (ms). "
            + "Idle connections are tested at this interval to detect stale connections proactively. "
            + "Set to 0 to disable keepalive probing. "
            + "When enabled, must be >= 30000 and less than jdbc_connection_max_lifetime_ms. "
            + "Invalid enabled values are silently disabled (reset to 0). "
            + "Default: 30000 (30 seconds)")
    public static long jdbc_connection_keepalive_time_ms = 30000L;

    @ConfField(mutable = false, comment = "Threshold for JDBC connection leak detection (ms). "
            + "If a connection is held longer than this, a warning is logged. "
            + "Set to 0 to disable. Default: 0 (disabled)")
    public static long jdbc_connection_leak_detection_threshold_ms = 0L;

    // The longest supported VARCHAR length.
    @ConfField(mutable = true)
    public static int max_varchar_length = 1048576;

    @ConfField(mutable = true)
    public static int adaptive_choose_instances_threshold = 32;

    @ConfField(mutable = true)
    public static boolean show_execution_groups = true;

    @ConfField(mutable = true, comment = "Whether enable virtual columns like _tablet_id_")
    public static boolean enable_virtual_columns = true;

    @ConfField(mutable = true)
    public static long max_bucket_number_per_partition = 1024;

    @ConfField(mutable = true)
    public static int max_column_number_per_table = 10000;

    @ConfField
    public static boolean enable_parser_context_cache = true;

    @ConfField
    public static boolean enable_concurrent_parse_optimization = false;

    // Whether restore tables into colocate group if the
    // backuped table is colocated
    @ConfField(mutable = true)
    public static boolean enable_colocate_restore = false;

    @ConfField
    public static boolean enable_alter_struct_column = true;

    // since thrift@0.16.0, it adds a default setting max_message_size = 100M which may prevent
    // large bytes to being deserialized successfully. So we give a 1G default value here.
    @ConfField(mutable = true)
    public static int thrift_max_message_size = 1024 * 1024 * 1024;

    @ConfField(mutable = true)
    public static int thrift_max_frame_size = 16384000;

    @ConfField(mutable = true)
    public static int thrift_max_recursion_depth = 64;

    @ConfField(mutable = true)
    public static double partition_hash_join_min_cardinality_rate = 0.3;

    /**
     * Analyze query which time cost exceeds *slow_query_analyze_threshold*
     * unit ms. default value 5000 ms
     */
    @ConfField(mutable = true)
    public static long slow_query_analyze_threshold = 5000;

    // whether to print sql before parser
    @ConfField(mutable = true)
    public static boolean enable_print_sql = false;

    @ConfField(mutable = false)
    public static int lake_remove_partition_thread_num = 8;

    /**
     * The remove process of lake table has been unified with partition erase process.
     * So this config is not needed, will be removed in the future.
     */
    @Deprecated
    @ConfField(mutable = false)
    public static int lake_remove_table_thread_num = 4;

    /**
     * Enable dropping tablet data cache before removing a table or partition in shared-data mode.
     * This helps to free up cache space proactively when data is being deleted.
     * Default: true
     */
    @ConfField(mutable = true)
    public static boolean lake_enable_drop_tablet_cache = true;

    @ConfField(mutable = true)
    public static int merge_commit_gc_check_interval_ms = 60000;

    @ConfField(mutable = true)
    public static int merge_commit_idle_ms = 3600000;

    @ConfField(mutable = false)
    public static int merge_commit_executor_threads_num = 4096;

    @ConfField(mutable = true)
    public static int merge_commit_txn_state_dispatch_retry_times = 3;

    @ConfField(mutable = true)
    public static int merge_commit_txn_state_dispatch_retry_interval_ms = 200;

    @ConfField(mutable = true)
    public static int merge_commit_be_assigner_schedule_interval_ms = 5000;

    @ConfField(mutable = true, comment = "Defines the maximum balance factor allowed " +
            "between any two nodes before triggering a balance")
    public static double merge_commit_be_assigner_balance_factor_threshold = 0.1;

    /**
     * Enable Arrow Flight SQL server only when the port is set to positive value.
     */
    @ConfField
    public static int arrow_flight_port = -1;

    /**
     * Largest request header block, in bytes, the Arrow Flight SQL server accepts - all headers of
     * one gRPC request together. The first request of a session carries the client's credential in
     * a header, and a JWT that lists many groups grows with them: two hundred group IDs, the most
     * Microsoft Entra ID puts into a token, come to about 10 KB. gRPC's own default is 8 KB, which
     * would refuse such a token before authentication even starts; the default here matches
     * http_max_header_size so the same token works on both channels.
     */
    @ConfField(comment = "Maximum size in bytes of the request header block the Arrow Flight SQL server "
            + "accepts. Raise it when clients send large JWTs, for example ones that list many groups.")
    public static int arrow_flight_max_header_size = 32768;

    @ConfField(comment = "Whether the Arrow Flight SQL server of the FE serves TLS (grpc+tls://). The FE also uses TLS "
            + "when it forwards Arrow Flight SQL requests to other FEs. Requires arrow_flight_ssl_cert_file and "
            + "arrow_flight_ssl_key_file: the FE does not start if they are missing or unreadable, if the key doesn't belong "
            + "to the certificate, or if the certificate has expired or is not valid yet. The connection to the Arrow Flight "
            + "server of a BE is not covered and stays plaintext. All FEs of a cluster must use the same setting.")
    public static boolean arrow_flight_ssl_enable = false;

    @ConfField(comment = "PEM file with the certificate (chain) of the Arrow Flight SQL server. Other FEs, and clients "
            + "when they fetch query results, connect to the FE by the host it advertises (usually its IP address), so the "
            + "certificate has to be valid for it.")
    public static String arrow_flight_ssl_cert_file = "";

    @ConfField(comment = "PEM file with the private key of arrow_flight_ssl_cert_file, unencrypted, in PKCS#8 "
            + "(BEGIN PRIVATE KEY) or PKCS#1 (BEGIN RSA PRIVATE KEY) format.")
    public static String arrow_flight_ssl_key_file = "";

    @ConfField(comment = "PEM file with the CA certificates to trust. An FE uses them to verify the FEs it connects to, "
            + "and the server uses them to verify client certificates when arrow_flight_ssl_require_client_auth is true. "
            + "If empty, the default trust store of the JVM is used to verify other FEs. The FE does not start if the file "
            + "holds no PEM certificate.")
    public static String arrow_flight_ssl_ca_cert_file = "";

    @ConfField(comment = "Whether to require clients to present a certificate signed by one of the CAs in "
            + "arrow_flight_ssl_ca_cert_file (mutual TLS). FEs present arrow_flight_ssl_cert_file as their own client "
            + "certificate when they connect to other FEs, so it has to be valid for client authentication too.")
    public static boolean arrow_flight_ssl_require_client_auth = false;

    @ConfField(mutable = true)
    public static int arrow_token_cache_size = 1024;

    // Expiration time (in seconds) for Arrow Flight SQL tokens. Default is 3 days.
    // Expired tokens will be removed from the cache and the associated connection will be closed.
    @ConfField(mutable = true)
    public static int arrow_token_cache_expire_second = 3600 * 24 * 3;

    @ConfField(mutable = true)
    public static int arrow_max_service_task_threads_num = 4096;

    // Maximum time in milliseconds that a subsequent query on the same Arrow Flight SQL connection will wait
    // for the previous query to finish before returning an error.
    @ConfField(mutable = true)
    public static long arrow_flight_sql_connection_query_wait_timeout_ms = 10_000;

    @ConfField(mutable = false)
    public static int query_deploy_threadpool_size = max(50, getRuntime().availableProcessors() * 10);

    @ConfField(mutable = true)
    public static long automated_cluster_snapshot_interval_seconds = 600;

    @ConfField(mutable = true)
    public static int max_historical_automated_cluster_snapshot_jobs = 100;

    /**
     * The URL to a JWKS service or a local file in the conf dir
     */
    @ConfField(mutable = false)
    public static String jwt_jwks_url = "";

    /**
     * String to identify the field in the JWT that identifies the subject of the JWT.
     * The default value is sub.
     * The value of this field must be the same as the user specified when logging into StarRocks.
     */
    @ConfField(mutable = false)
    public static String jwt_principal_field = "sub";

    /**
     * Specifies a list of string. One of that must match the value of the JWT's issuer (iss) field in order to consider
     * this JWT valid. The iss field in the JWT identifies the principal that issued the JWT.
     */
    @ConfField(mutable = false)
    public static String[] jwt_required_issuer = {};

    /**
     * Specifies a list of strings. For a JWT to be considered valid, the value of its 'aud' (Audience) field must match
     * at least one of these strings.
     */
    @ConfField(mutable = false)
    public static String[] jwt_required_audience = {};

    /**
     * The authorization URL. The URL a user's browser will be redirected to in order to begin the OAuth2 authorization process
     */
    @ConfField(mutable = false)
    public static String oauth2_auth_server_url = "";

    /**
     * The URL of the endpoint on the authorization server which StarRocks uses to obtain an access token
     */
    @ConfField(mutable = false)
    public static String oauth2_token_server_url = "";

    /**
     * The public identifier of the StarRocks client.
     */
    @ConfField(mutable = false)
    public static String oauth2_client_id = "";

    /**
     * The secret used to authorize StarRocks client with the authorization server.
     */
    @ConfField(mutable = false, sensitive = true)
    public static String oauth2_client_secret = "";

    /**
     * The URL to redirect to after OAuth2 authentication is successful.
     * OAuth2 will send the authorization_code to this URL.
     * Normally it should be configured as http://starrocks-fe-url:fe-http-port/api/oauth2
     */
    @ConfField(mutable = false)
    public static String oauth2_redirect_url = "";

    /**
     * Maximum duration of the authorization connection wait time. Default is 5m.
     */
    @ConfField(mutable = false)
    public static Long oauth2_connect_wait_timeout = 300L;

    /**
     * The URL to a JWKS service or a local file in the conf dir
     */
    @ConfField(mutable = false)
    public static String oauth2_jwks_url = "";

    /**
     * String to identify the field in the JWT that identifies the subject of the JWT.
     * The default value is sub.
     * The value of this field must be the same as the user specified when logging into StarRocks.
     */
    @ConfField(mutable = false)
    public static String oauth2_principal_field = "sub";

    /**
     * Specifies a string that must match the value of the JWT's issuer (iss) field in order to consider this JWT valid.
     * The iss field in the JWT identifies the principal that issued the JWT.
     */
    @ConfField(mutable = false)
    public static String oauth2_required_issuer = "";

    /**
     * Specifies a string that must match the value of the JWT's Audience (aud) field in order to consider this JWT valid.
     * The aud field in the JWT identifies the recipients that the JWT is intended for.
     */
    @ConfField(mutable = false)
    public static String oauth2_required_audience = "";

    /**
     * The name of the group provider. If there are multiple, separate them with commas.
     */
    @ConfField(mutable = true)
    public static String[] group_provider = {};

    /**
     * Used to refresh the ldap group cache. All ldap group providers share the same thread pool.
     */
    @ConfField(mutable = false)
    public static int group_provider_refresh_thread_num = 4;

    /**
     * Connect timeout, in milliseconds, for a file group provider whose `group_file_url` is an http(s)
     * URL. Must be positive.
     * <p>
     * Without a bound the fetch can hang forever on a server that accepts the connection and never
     * answers - and it runs not only on the statement's own session but on the journal replay thread,
     * where it would stop the FE from applying this and every later metadata operation, and from becoming
     * ready at all during a restart.
     */
    @ConfField(mutable = true)
    public static int group_provider_http_connect_timeout_ms = 5000;

    /**
     * Read timeout, in milliseconds, for a file group provider whose `group_file_url` is an http(s) URL.
     * Must be positive. Bounds how long a connected server may stay silent before the fetch fails; see
     * `group_provider_http_connect_timeout_ms` for why the fetch must be bounded at all.
     */
    @ConfField(mutable = true)
    public static int group_provider_http_read_timeout_ms = 30000;

    @ConfField(mutable = true)
    public static boolean transaction_state_print_partition_info = true;

    @ConfField(mutable = true)
    public static int max_show_proc_transactions_entry = 2000;

    /**
     *  max partition meta count will be returned when BE/CN call GetPartitionsMeta
     *  if one table's partition count exceeds this, it will return all partitions for this table
     */
    @ConfField(mutable = true)
    public static int max_get_partitions_meta_result_count = 100000;

    /**
     *  max load record count will be returned when BE/CN call GetLoads
     *  a page is cut at a job boundary, so a single job's rows are never split across pages.
     */
    @ConfField(mutable = true)
    public static int max_get_loads_result_count = 10000;

    @ConfField(mutable = true, comment = "Whether to collect and expose the per-partition LAST_ACCESS_TIME " +
            "(the last time a partition was scanned by a user query) in SHOW PARTITIONS and " +
            "information_schema.partitions_meta. When disabled, the access time is neither recorded nor aggregated " +
            "across FEs and the LAST_ACCESS_TIME column shows NULL.")
    public static boolean enable_collect_partition_access_time = false;

    @ConfField(mutable = true, comment = "Interval in seconds at which each FE flushes its own collected " +
            "per-partition LAST_ACCESS_TIME to the internal _statistics_.partition_access_time table for " +
            "durability across restart/failover. Only effective when enable_collect_partition_access_time is true.")
    public static int partition_access_time_flush_interval_sec = 600;

    @ConfField(mutable = false)
    public static int max_spm_cache_baseline_size = 1000;

    /**
     * The process must be stopped after the load balancing detection becomes Unhealthy,
     * otherwise the new connection will still be forwarded to the machine where the FE node is located,
     * causing the connection to fail.
     */
    @ConfField(mutable = true)
    public static long min_graceful_exit_time_second = 15;

    /**
     * timeout for graceful exit
     */
    @ConfField(mutable = true)
    public static long max_graceful_exit_time_second = 60;

    @ConfField(mutable = true)
    public static long default_statistics_output_row_count = 1L;

    /**
     * Default estimated bytes per row used by {@code RowCountEstimator} when the file format
     * is unknown or does not support schema-based size estimation (e.g. SEQUENCE files).
     * This value is divided into the total file size to produce an approximate row count for
     * external file tables that have no statistics collected yet.
     */
    @ConfField(mutable = true)
    public static long connector_row_size_estimate_bytes = 256L;

    /**
     * Whether to use range distribution as the default table distribution when a table or
     * materialized view is created without an explicit DISTRIBUTED BY clause.
     * <p>
     * Range distribution (with dynamic tablet split/merge) is only functional in shared-data mode,
     * so this config only takes effect there; it has no effect in shared-nothing mode. Setting it to
     * false disables the shared-data default, so a table/MV created without a DISTRIBUTED BY clause
     * uses the previous default distribution behavior (PRIMARY KEY -> hash, DUPLICATE KEY -> random,
     * and AGGREGATE/UNIQUE KEY then require an explicit DISTRIBUTED BY clause). The INVISIBLE session
     * variable enable_range_distribution can still opt in per session, in any run mode.
     */
    @ConfField(mutable = true, comment = "Whether to use range distribution as the default table "
            + "distribution in shared-data mode. Has no effect in shared-nothing mode.")
    public static boolean enable_range_distribution = true;

    /**
     * Whether to use range distribution as the default distribution of an asynchronous materialized
     * view created without an explicit DISTRIBUTED BY clause. This is the materialized view half of
     * enable_range_distribution, split off so that a cluster can adopt range-distributed tables
     * without changing how its materialized views are distributed.
     * <p>
     * The default selects range distribution only when this config and enable_range_distribution are
     * both true, in shared-data mode. Otherwise a materialized view created without a DISTRIBUTED BY
     * clause uses the previous default distribution behavior (incrementally refreshed -> hash over
     * its key columns, otherwise random), even where a table would be range-distributed. Range
     * distribution has no DISTRIBUTED BY syntax, so with this config off the INVISIBLE session
     * variable enable_range_distribution is the only remaining way to ask for it.
     */
    @ConfField(mutable = true, comment = "Whether to use range distribution as the default "
            + "materialized view distribution in shared-data mode. Takes effect only when "
            + "enable_range_distribution is also true. Has no effect in shared-nothing mode.")
    public static boolean enable_mv_range_distribution = false;

    /**
     * The default scheduler interval for tablet reshard jobs.
     */
    @ConfField(mutable = false, comment = "The default scheduler interval for tablet reshard jobs. "
            + "Also drives the colocate checker's tick cadence on shared-data clusters.")
    public static long tablet_reshard_job_scheduler_interval_ms = 10;

    /**
     * How long a finished tablet reshard job is kept. Vacuum reads recently finished jobs, so a finished job is kept
     * for at least lake_autovacuum_grace_period_minutes and lake_fullvacuum_meta_expired_seconds even when this is
     * smaller.
     */
    @ConfField(mutable = true, comment = "How long a finished tablet reshard job is kept. A finished job is kept for at "
            + "least lake_autovacuum_grace_period_minutes and lake_fullvacuum_meta_expired_seconds even when this is "
            + "smaller, because vacuum reads recently finished jobs.")
    public static long tablet_reshard_history_job_keep_max_ms = 3 * 24 * 3600 * 1000; // 3 days

    /**
     * The max number of tablets can do tablet splitting and merging in parallel.
     */
    @ConfField(mutable = true, comment = "The max number of tablets can do tablet splitting and merging in parallel.")
    public static long tablet_reshard_max_parallel_tablets = 10 * 1024;

    /**
     * Tablet splitting and merging will make tablet size around this value.
     *
     * <p>While this value is positive, a range-distributed table with the tablet_reshard_target_size table
     * property uses that property in its place. Zero disables automatic split and merge for every table,
     * including tables with the property.
     */
    @ConfField(mutable = true, comment = "Tablet splitting and merging will make tablet size around this value. "
            + "While it is positive, a range-distributed table with the tablet_reshard_target_size table property "
            + "uses that property instead. Zero disables automatic split and merge for every table, including "
            + "tables with the property.")
    public static long tablet_reshard_target_size = 10L * 1024L * 1024L * 1024L;

    /**
     * The max number of new tablets that an old tablet can be split into.
     */
    @ConfField(mutable = true, comment = "The max number of new tablets that an old tablet can be split into.")
    public static int tablet_reshard_max_split_count = 1024;

    @ConfField(mutable = true, comment = "Max number of tablets the range-colocate checker sends to StarOS in a "
            + "single getShardInfo membership-read batch RPC on shared-data clusters; values < 1 are treated as 1.")
    public static int tablet_reshard_colocate_checker_membership_batch_size = 1000;

    @ConfField(mutable = true, comment = "Max number of PACK shard groups the range-colocate checker sends to StarOS "
            + "in a single queryShardGroupStable placement-convergence batch RPC. Each group's stability check is "
            + "computed server-side, so a smaller batch bounds per-RPC latency (the full result is assembled across "
            + "repeated calls); values < 1 are treated as 1.")
    public static int tablet_reshard_colocate_checker_convergence_batch_size = 64;

    /**
     * The minimum size of a tablet produced by pre-split. Bounds the compute-node alignment
     * during pre-split so that splitting a small load across many compute nodes does not
     * carve tablets smaller than this value. Should be <= tablet_reshard_target_size.
     *
     * <p>Also the smallest tablet the adaptive split produces while it widens an under-provisioned index -- an
     * index holding fewer tablets than the bound and less data than that many target sizes gets its free slots
     * one child at a time, largest pieces first, among the tablets the size-based split does not already split,
     * but never a child below this -- so raising this to tune pre-split also delays that split. The bound is the warehouse's
     * compute-node count capped by tablet_reshard_max_split_count, so lowering that configuration lowers the
     * tablet count at which it stops.
     *
     * <p>A value at or above the table's own target size (the tablet_reshard_target_size table property of a
     * range-distributed table that has one, else the tablet_reshard_target_size configuration) turns the
     * adaptive split off for that table.
     */
    @ConfField(mutable = true, comment = "Minimum size of a tablet produced by pre-split, and the smallest "
            + "tablet the adaptive split produces while it widens an under-provisioned index. "
            + "Should be no larger than tablet_reshard_target_size; setting it at or above a table's target size (its "
            + "tablet_reshard_target_size table property if it has one, else the tablet_reshard_target_size "
            + "configuration) disables the adaptive split for that table.")
    public static long tablet_reshard_min_split_size = 2L * 1024L * 1024L * 1024L;

    @ConfField(mutable = true, comment = "TTL in milliseconds for the range-colocate checker's "
            + "placement-convergence negative cache. Within this window a PACK shard group last "
            + "reported not-yet-converged by StarOS is not re-queried, throttling the per-tick "
            + "queryShardGroupStable load while a group is still migrating. Only not-converged "
            + "results are cached, so a stale entry only delays the group's stable flip by up to "
            + "this window (never a premature flip); values <= 0 disable the cache.")
    public static long tablet_reshard_colocate_checker_convergence_cache_ttl_ms = 1000;

    @ConfField(mutable = true, comment = "Whether to enable tablet merge in tablet reshard. " +
            "Only takes effect for tables in clusters with run_mode=shared_data.")
    public static boolean tablet_reshard_enable_tablet_merge = false;

    @ConfField(mutable = true, comment = "Max number of new tablets one source tablet may be split into when the "
            + "split drags a full UNSHARE rewrite behind it -- a range-distributed primary-key table whose ORDER BY "
            + "key differs from the primary key. Such a split cannot range-filter the parent's shared segments, so "
            + "every child is rewritten wholesale; a wide fan-out multiplies that read amplification. Further "
            + "clamped by tablet_reshard_max_split_count. Values <= 1 disable this extra clamp.")
    public static int tablet_reshard_orderby_max_split_count = 2;

    @ConfField(mutable = true, comment = "Max number of source tablets one split job may SPLIT when the split drags "
            + "a full UNSHARE rewrite behind it. The largest tablets are chosen first. Note this bounds the split "
            + "fan-out, not the rewrite: every untouched sibling still becomes an IdenticalTablet in the replacement "
            + "index and the UNSHARE compaction is partition-wide, so it rewrites those too. Values <= 0 mean the "
            + "warehouse's compute-node count.")
    public static int tablet_reshard_orderby_max_split_tablets_per_job = 0;

    @ConfField(mutable = true, comment = "Quiet period, in seconds, after the previous tablet reshard job on a table "
            + "finishes before an auto split may trigger again, for tables whose split drags a full UNSHARE rewrite "
            + "behind it. Gives size-tiered compaction a window to drain the small files that accumulated while the "
            + "partition's compaction slot was held. Values <= 0 disable the wait.")
    public static int tablet_reshard_orderby_split_interval_second = 180;

    @ConfField(mutable = true, comment = "Whether to enable Sample-Based Tablet Pre-Split for "
            + "INSERT INTO ... SELECT FROM FILES() loads. Default on as of v4.1.0 after the GA gate. "
            + "Set to false to disable cluster-wide. The session variable enable_tablet_pre_split "
            + "must also be true for pre-split to run.")
    public static boolean enable_tablet_pre_split_for_insert_from_files = true;

    @ConfField(mutable = true, comment = "Whether to enable Sample-Based Tablet Pre-Split for "
            + "Broker Load. Default on as of v4.1.0 after the GA gate. Set to false to disable "
            + "cluster-wide. The session variable enable_tablet_pre_split must also be true for "
            + "pre-split to run.")
    public static boolean enable_tablet_pre_split_for_broker_load = true;

    @ConfField(mutable = true, comment = "Whether to enable Sample-Based Tablet Pre-Split for "
            + "INSERT INTO ... SELECT FROM <table> loads whose source is an internal OLAP table or a "
            + "table in an external catalog (views excluded), including explicit real/temp partitions "
            + "and static/dynamic overwrite. Default on as of v4.1.0 after the GA gate. Set to false "
            + "to disable cluster-wide. The session variable enable_tablet_pre_split must also be "
            + "true for pre-split to run.")
    public static boolean enable_tablet_pre_split_for_insert_from_table = true;

    @ConfField(mutable = true, comment = "Whether to enable Sample-Based Tablet Pre-Split for the "
            + "refresh of a range-distributed incremental materialized view. Such a view is keyed by a "
            + "hidden row-id column whose value domain is known, so its boundaries are derived rather "
            + "than sampled and no data is read. Set to false to disable cluster-wide. The session "
            + "variable enable_tablet_pre_split must also be true for pre-split to run.")
    public static boolean enable_tablet_pre_split_for_mv_refresh = true;

    @ConfField(mutable = true, comment = "Wall-clock budget for the pre-submit phase of "
            + "Sample-Based Tablet Pre-Split (sample + plan boundaries + build reshard job). "
            + "On expiry the coordinator skips pre-split and the load proceeds against the "
            + "original single tablet. Default 300s: the data-tier sampler can take tens of "
            + "seconds on large datasets / slow object storage (a ~40GB many-file Parquet "
            + "load sampled in ~78s in testing), and this budget mainly bites large loads — "
            + "exactly the ones pre-split benefits; small loads sample in well under a second "
            + "regardless. The load stays PENDING for at most this long during sampling, so "
            + "keep it below the load's own timeout.")
    public static long tablet_pre_split_pre_submit_timeout_seconds = 300L;

    @ConfField(mutable = true, comment = "Maximum time the coordinator will wait for an admitted "
            + "Sample-Based Tablet Pre-Split reshard job. Broker Load and an INSERT OVERWRITE that "
            + "runs as a dynamic overwrite wait only until the job's new tablet layout is installed; "
            + "other "
            + "loads wait for it to reach FINISHED. All wait synchronously and on expiry proceed "
            + "without abort — the load "
            + "then plans against the currently visible tablet layout (still the original layout "
            + "if the daemon has not yet transitioned, or partially / fully post-split if the "
            + "daemon raced past the wait), and the hard-cap counter records the timeout. The "
            + "strict runPreSplit wrapper used by tests aborts the calling load via "
            + "PreSplitPostSubmitTimeoutException. For Broker Load the wait runs after the broker "
            + "pending task resolves file statuses but before beginTxn opens T_load — the wait "
            + "occupies a pending_load_task_scheduler thread for at most this many seconds per "
            + "table, so size max_broker_load_job_concurrency accordingly when many concurrent "
            + "Broker Loads target a pre-splittable layout. Operator note: the Broker Load remains "
            + "PENDING in SHOW LOAD during the wait and is still subject to its own timeoutSecond — "
            + "set this well below the smallest Broker Load timeout in normal use.")
    public static long tablet_pre_split_post_submit_wait_seconds = 300L;

    @ConfField(mutable = true, comment = "Soft byte cap on the FE-side accumulation buffer of the "
            + "data-tier reservoir sampler used by Sample-Based Tablet Pre-Split. The sampler stops "
            + "reading once accumulated values exceed this limit. The first row is always admitted "
            + "so an oversize row still produces a non-empty sample.")
    public static long tablet_pre_split_sample_byte_limit = 16L * 1024L * 1024L;

    @ConfField(mutable = true, comment = "Soft limit on the source-file bytes the Sample-Based Tablet Pre-Split "
            + "data tier scans for a Broker Load or INSERT-from-FILES load. A larger input is sampled from a "
            + "subset of its files, so sampling time no longer grows with the input, while the tablet count is "
            + "still sized from every file. Files are sorted by path and picked at even byte intervals, which "
            + "favors larger files; each path partition (COLUMNS FROM PATH / columns_from_path) gets a share in "
            + "proportion to its bytes and at least one file. Files are taken whole, so a scan can exceed the "
            + "limit. The exception is a partition column read from the file data rather than from the path, or "
            + "path and literal partition columns mixed: every file is then still scanned, because a subset "
            + "could miss whole partitions. 0 scans every file.")
    public static long tablet_pre_split_data_tier_scan_byte_limit = 4L * 1024L * 1024L * 1024L;

    @ConfField(mutable = true, comment = "Fewest files the Sample-Based Tablet Pre-Split data tier scans "
            + "once it samples a subset of a load's files (see tablet_pre_split_data_tier_scan_byte_limit), "
            + "so the sample spans enough independent files even when each file is large or holds only a narrow "
            + "range of the sort key. Split across path partitions by bytes. This floor can take the scan above the "
            + "byte limit, but adds no files once the scan reaches four times that limit. A positive "
            + "tablet_pre_split_data_tier_max_scan_files takes precedence.")
    public static int tablet_pre_split_data_tier_min_scan_files = 64;

    @ConfField(mutable = true, comment = "Most files the Sample-Based Tablet Pre-Split data tier scans once it "
            + "samples a subset of a load's files (see tablet_pre_split_data_tier_scan_byte_limit). Every file in "
            + "a subset costs FILES one metadata lookup before it reads anything, so a subset of many small "
            + "files would otherwise stall on thousands of lookups. Split across path partitions by bytes; every "
            + "partition keeps at least one file, so the cap can be exceeded by up to one file per partition; "
            + "with more partitions than the cap, only the heaviest are sampled, one file each. 0 or a negative "
            + "value removes the cap.")
    public static int tablet_pre_split_data_tier_max_scan_files = 512;

    @ConfField(mutable = true, comment = "Maximum overlap fraction tolerated when Sample-Based "
            + "Tablet Pre-Split's meta tier (Parquet/ORC row-group metadata) computes boundaries. "
            + "Above this threshold the cumulative-row count stops being monotone in sorted-min "
            + "order so meta tier falls back to data tier (row sampling).")
    public static double tablet_pre_split_meta_tier_overlap_threshold = 0.3;

    @ConfField(mutable = true, comment = "Number of Parquet/ORC footers the Sample-Based Tablet "
            + "Pre-Split meta tier reads concurrently from a file-backed load source (FILES() or "
            + "Broker Load). Footer reads are independent per file and the sampler sorts the "
            + "aggregated stats, so concurrency only cuts the wall time of the pre-split hook "
            + "(each footer is a remote round-trip; a many-file source otherwise serializes "
            + "hundreds of round-trips). 1 disables concurrency.")
    public static int tablet_pre_split_meta_tier_footer_read_parallelism = 16;

    @ConfField(mutable = true, comment = "Maximum number of predicted target partitions a single "
            + "Sample-Based Tablet Pre-Split invocation will operate on. Excess predicted partitions "
            + "(the lightest: fewest input bytes when the data tier knows them per partition, otherwise fewest "
            + "sampled rows) are dropped and fall back to runtime auto-create "
            + "with no pre-split. Bounds hook latency on pathological multi-partition loads. Set to "
            + "zero or a negative value to disable the cap.")
    public static int tablet_pre_split_max_partitions_per_load = 32;

    /**
     * Target tablet size Sample-Based Tablet Pre-Split sizes a load's split count against, in bytes.
     * Zero (the default) inherits tablet_reshard_target_size. A range-distributed table with the
     * tablet_reshard_target_size table property is pre-split against that property instead while the
     * tablet_reshard_target_size configuration is positive.
     *
     * <p>Exists so pre-split can be tuned independently of the background split/merge daemon.
     * The daemon keeps each table's tablets near that table's target (its tablet_reshard_target_size
     * property while set and the tablet_reshard_target_size configuration is positive, otherwise that
     * configuration), so lowering a target to buy more write parallelism for one load would also shrink
     * every unrelated tablet that follows it. Lowering this value instead only affects how finely a load's
     * target partitions are pre-split; the daemon still converges them back toward their table's target
     * afterwards, so a load can be written in parallel without permanently raising the cluster's tablet count.
     */
    @ConfField(mutable = true, comment = "Target tablet size in bytes that Sample-Based Tablet "
            + "Pre-Split sizes a load's split count against. Zero (default) inherits "
            + "tablet_reshard_target_size. A range-distributed table with the tablet_reshard_target_size table "
            + "property is pre-split against that property instead while the tablet_reshard_target_size "
            + "configuration is positive. Lower it to give a load more write parallelism without shrinking "
            + "every tablet in the cluster: the background split/merge daemon keeps using "
            + "tablet_reshard_target_size, so it merges the finer tablets back afterwards.")
    public static long tablet_pre_split_target_size = 0L;

    /**
     * Whether to enable tracing historical nodes when cluster scale
     */
    @ConfField(mutable = true)
    public static boolean enable_trace_historical_node = false;

    /**
     * The max size of the thread pool for deploy serialization.
     * If set to -1, it means same as cpu core number.
     * Values smaller than cpu core number are treated as cpu core number.
     */
    @ConfField(mutable = true)
    public static int deploy_serialization_thread_pool_size = -1;

    /**
     * The min size (core pool size) of the thread pool for deploy serialization.
     */
    @ConfField(mutable = true)
    public static int deploy_serialization_min_thread_pool_size = 1;

    /**
     * The size of the queue for deploy serialization thread pool.
     * If set to -1, it means same as cpu core number * 2.
     */
    @ConfField
    public static int deploy_serialization_queue_size = -1;

    @ConfField(comment = "Enable case-insensitive catalog/database/table names. " +
            "Only configurable during cluster initialization, immutable once set.")
    public static boolean enable_table_name_case_insensitive = false;

    @ConfField(mutable = true, comment = "Enable desensitize sql in query dump")
    public static boolean enable_desensitize_query_dump = false;

    @ConfField(mutable = true, comment = "The threshold to flatten compound predicate from deep tree to a balanced tree to " +
            "avoid stack over flow")
    public static int compound_predicate_flatten_threshold = 512;

    @ConfField public static int ui_queries_sql_statement_max_length = 128;

    @ConfField(mutable = true)
    public static boolean enable_hudi_lib_internal_metadata_table = true;

    /**
     * http_request function settings
     * Admin-enforced SSL verification for http_request function.
     * If true, SSL peer and host verification cannot be disabled via session variables.
     */
    @ConfField(mutable = true, comment = "Enforce SSL verification for http_request function (cannot be disabled by users)")
    public static boolean http_request_ssl_verification_required = true;

    /**
     * http_request function SSRF protection settings
     * Security level: 1=TRUSTED (allow all), 2=PUBLIC (block private IPs),
     * 3=RESTRICTED (require allowlist, default), 4=PARANOID (block all requests)
     */
    @ConfField(mutable = true, comment = "HTTP request security level for SSRF protection: " +
            "1=TRUSTED (allow all), 2=PUBLIC (block private IPs), " +
            "3=RESTRICTED (require allowlist, default), 4=PARANOID (block all requests)")
    public static int http_request_security_level = 3;

    @ConfField(mutable = true, comment = "Comma-separated list of allowed IPv4 addresses for http_request function. " +
            "Example: '192.168.1.1' or '10.0.0.1,172.16.0.1'")
    public static String http_request_ip_allowlist = "";

    @ConfField(mutable = true, comment = "Comma-separated list of regex patterns for allowed hostnames in http_request function")
    public static String http_request_host_allowlist_regexp = "";

    @ConfField(mutable = true, comment = "Allow private IPs (127.x, 10.x, 192.168.x, 172.16-31.x) if in allowlist. " +
            "Default false for security. Set true to allow internal service calls.")
    public static boolean http_request_allow_private_in_allowlist = false;

    @ConfField(mutable = true, comment = "The maximum number of low-cardinality dictionary-optimized columns listed " +
            "in the dict_col field of each scan node in EXPLAIN VERBOSE output. When a scan node has more applied " +
            "dictionary columns than this value, the list is truncated and followed by an ellipsis. Values less than " +
            "or equal to 0 are treated as 0, which truncates the list entirely.")
    public static int explain_dict_column_size = 5;

    @ConfField(mutable = true, comment = "Safety net for the failpoint pause mode. A thread parked " +
            "at a failpoint armed with ADMIN ENABLE FAILPOINT ... WITH PAUSE resumes after this many " +
            "seconds even if ADMIN DISABLE FAILPOINT is never issued, so a forgotten pause cannot " +
            "wedge a node until it is restarted. Values below 1 are clamped to 1. The value is also " +
            "sent to BEs/CNs with the arming request, so an FE pause and a BE pause always share one " +
            "timeout.")
    public static int failpoint_pause_timeout_second = 300;

    /**
     * How the FE reacts when a metadata lock is requested on an object the internal catalog does
     * not own -- a database from an external catalog, or a placeholder table id such as the
     * {@code -1} BaseTableInfo default. Such an id names nothing the lock manager can protect: it
     * either never collides (a lock nobody else can take) or collides with everything (every
     * external base table on one lock).
     *
     * {@code off} skips the check, {@code warn} logs the violation with a stack and lets the
     * operation proceed, {@code error} refuses it. Mutable, so a deployment can start at
     * {@code warn}, confirm its logs are clean and tighten to {@code error} without a restart.
     * Unrecognized values behave as {@code warn}.
     */
    @ConfField(mutable = true)
    public static String lock_target_validation_mode = "warn";

    /**
     * How the FE reacts when it contacts an external system -- a Hive metastore, a JDBC source, an
     * Iceberg REST catalog, a thrift peer -- while holding an FE metadata lock. The lock's hold
     * time then becomes that system's round-trip time, and every waiter pays it: transaction
     * publish takes the table lock with a 1000ms {@code tryLock}, so one slow call inside a
     * critical section fails a load rather than merely delaying a query.
     *
     * The check sits at the last layer the FE owns before a socket is used, so a cache hit never
     * reaches it: every violation reported is a request that really went out.
     *
     * {@code off} skips the check, {@code warn} logs the violation with the offending caller's
     * stack and lets the call proceed, {@code error} refuses it. Unlike
     * {@link #lock_target_validation_mode} this rule ships knowing its violation set is not yet
     * empty, so {@code warn} is the only sane default: it turns those sites from a reviewer's
     * memory into a log you can aggregate by transport. Mutable, so a deployment can tighten to
     * {@code error} without a restart once its logs are clean. Unrecognized values behave as
     * {@code warn}.
     */
    @ConfField(mutable = true)
    public static String lock_blocking_call_validation_mode = "warn";

    /**
     * How the FE reacts when a published native table or materialized view is copied for planning
     * ({@code OlapTable#copyOnlyForQuery}) by a thread that holds neither that table's READ/WRITE lock
     * nor its database's. The copy walks the live partition and index maps, so a concurrent DDL, an
     * INSERT OVERWRITE swapping partitions or a follower's replayer can change them under it: the
     * statement fails with a ConcurrentModificationException, or plans off half-applied metadata.
     *
     * {@code off} skips the check, {@code warn} logs the violation with the copier's stack and lets
     * the copy proceed, {@code error} refuses it. Mutable. Unrecognized values behave as {@code warn}.
     */
    @ConfField(mutable = true)
    public static String lock_snapshot_copy_validation_mode = "warn";

    /**
     * Minimum interval in milliseconds between lock-invariant violation log lines <b>from the same
     * call site</b>. Throttling per site rather than globally keeps a busy violating site from
     * crowding out every other one, and a site that has not been seen before always logs its first
     * occurrence. Violation counts stay exact regardless of what the throttle drops.
     *
     * Set to 0 to log every violation while investigating.
     */
    @ConfField(mutable = true)
    public static long lock_invariant_violation_log_interval_ms = 10000;

}
