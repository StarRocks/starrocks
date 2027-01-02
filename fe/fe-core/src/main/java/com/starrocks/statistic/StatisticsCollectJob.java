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

package com.starrocks.statistic;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Stopwatch;
import com.google.common.collect.HashBasedTable;
import com.google.common.collect.Lists;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.InternalCatalog;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.qe.AuditInternalLog;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.QueryState;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.StatisticsType;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.thrift.TStatisticData;
import com.starrocks.type.Type;
import com.starrocks.type.VarcharType;
import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.lang.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.velocity.VelocityContext;
import org.apache.velocity.app.VelocityEngine;
import org.jetbrains.annotations.NotNull;

import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.Collectors;

public abstract class StatisticsCollectJob {
    private static final Logger LOG = LogManager.getLogger(StatisticsMetaManager.class);

    // Backend conditions that say nothing about the statement that ran into them and stop being true on
    // their own, so a statistics job waits them out instead of failing. Matched as text because that is
    // all the backend sends back; the strings are stable and come from:
    //   - "too many versions": the storage engine rejecting writes until compaction catches up. Matched ignoring
    //     case, since the backend capitalizes it differently depending on where it fires.
    //   - SHARED_MEMORY_EXHAUSTED_MARKERS: see isSharedMemoryExhausted.
    protected static final String TOO_MANY_VERSIONS_MARKER = "too many versions";

    // MemTracker::err_msg in be/src/runtime/mem_tracker.cpp ends every memory-limit error with a sentence
    // fixed by the type of the tracker that was exceeded. These are the trackers whose budget is shared with
    // other queries - the whole backend, the query pool (which default_wg reports as well), a resource group
    // and a resource group's shared memory pool - so running into one says the neighbours are using it, and
    // stops being true once they finish. The leading "Memory of <label>" names the tracker, but resource
    // groups carry user-chosen labels, so only "process" is matched there, for messages that lack the
    // closing sentence.
    //
    // A tracker that belongs to this statement alone - the single-query limit, or a resource group's
    // big-query limit ("exceed the big query limit of the resource group", deliberately not matched by
    // "exceed the limit of the resource group [") - means the statement is too large for its own budget and
    // would fail the same way however often it is retried. So would anything unrecognised: this is an
    // allowlist, and a message matching none of these fails immediately.
    private static final List<String> SHARED_MEMORY_EXHAUSTED_MARKERS = List.of(
            "Memory of process exceed limit",
            "exceed the limit of BE",
            "exceed the limit of query pool",
            "exceed the limit of the resource group [",
            "exceed the limit of resource group memory pool [");

    // Exhausting a shared memory budget is transient, so a rejected statistics statement is retried after a
    // pause instead of being counted as a failure. Short first, since the spike this was written for cleared
    // in about a second; the later step covers a longer-running neighbour without pinning the job to a
    // backend that is genuinely saturated - once these are exhausted the statement counts as failed and the
    // job's usual tolerance rules apply.
    //
    // Only the external-table jobs wait: the native paths keep failing immediately, as they always have.
    private static final long[] SHARED_MEMORY_RETRY_BACKOFF_MS = {10_000L, 30_000L};

    // Total time this job has already spent waiting for a backend to free memory, charged against
    // Config.connector_table_analyze_memory_backoff_budget_second. Waiting is only worth it while the
    // shortage is a passing spike. Under a sustained one every statement is rejected, so an unbounded
    // per-statement retry turns into a job that sleeps for its entire deadline while occupying one of the
    // few analyze slots (connector_table_query_trigger_analyze_max_running_task_num) - starving every other
    // table of statistics to keep retrying the one table the cluster currently has no memory for. Past the
    // budget the job stops waiting and degrades to the pre-retry behaviour: failures count, tolerance
    // decides, and the job ends soon enough to be re-triggered when the cluster has recovered.
    private long sharedMemoryBackoffSpentMs = 0;

    protected final Database db;
    protected final Table table;
    protected final List<String> columnNames;
    protected final List<Type> columnTypes;

    protected final StatsConstants.AnalyzeType analyzeType;

    // statistics types are empty on single column statistics jobs.
    protected List<StatisticsType> statisticsTypes;
    protected final StatsConstants.ScheduleType scheduleType;
    protected final Map<String, String> properties;
    protected Priority priority;

    // for multi-column combined statistics job.
    // Using group is to support automatic collection of all predicate columns of a table in the future.
    protected final List<List<String>> columnGroups;

    // for partition first load to collect statistics with sample strategy.
    // After the partition is first imported, we cannot immediately get the tablet row count.
    // we need to wait the tabletStatMgr to sync in the background. so we collect row num for each tablet.
    // partition_id -> tablet_id -> row_count
    protected com.google.common.collect.Table<Long, Long, Long> partitionTabletRowCounts = HashBasedTable.create();

    protected StatisticsCollectJob(Database db, Table table, List<String> columnNames,
                                   StatsConstants.AnalyzeType analyzeType, StatsConstants.ScheduleType scheduleType,
                                   Map<String, String> properties) {
        this(db, table, columnNames, columnNames.stream().map(table::getColumn).map(Column::getType).collect(Collectors.toList()),
                analyzeType, scheduleType, properties, List.of(), List.of());
    }

    protected StatisticsCollectJob(Database db, Table table, List<String> columnNames, List<Type> columnTypes,
                                   StatsConstants.AnalyzeType analyzeType, StatsConstants.ScheduleType scheduleType,
                                   Map<String, String> properties) {
        this(db, table, columnNames, columnTypes, analyzeType, scheduleType, properties, List.of(), List.of());
    }

    protected StatisticsCollectJob(Database db, Table table, List<String> columnNames, List<Type> columnTypes,
                                   StatsConstants.AnalyzeType analyzeType, StatsConstants.ScheduleType scheduleType,
                                   Map<String, String> properties, List<StatisticsType> statisticsTypes,
                                   List<List<String>> columnGroups) {
        this.db = db;
        this.table = table;
        this.columnNames = columnNames;
        this.columnTypes = columnTypes;
        this.analyzeType = analyzeType;
        this.scheduleType = scheduleType;
        this.properties = properties;
        this.statisticsTypes = statisticsTypes;
        this.columnGroups = columnGroups;
    }

    protected static final VelocityEngine DEFAULT_VELOCITY_ENGINE;

    static {
        DEFAULT_VELOCITY_ENGINE = new VelocityEngine();
        // close velocity log
        DEFAULT_VELOCITY_ENGINE.setProperty(VelocityEngine.RUNTIME_LOG_REFERENCE_LOG_INVALID, false);
    }

    // Only triggered INSERT, OVERWRITE, and UPDATE jobs set this after the factory has resolved the logical partitions.
    private List<Long> firstLoadRowCountPartitions;

    void markFirstLoadRowCountScope() {
        firstLoadRowCountPartitions = BasicStatsMeta.boundedRefreshPartitions(getCollectedPartitionIds());
    }

    List<Long> getFirstLoadRowCountPartitions() {
        return firstLoadRowCountPartitions;
    }

    // Legacy table-wide SAMPLE and other jobs cannot declare a partition scope.
    List<Long> getCollectedPartitionIds() {
        return null;
    }

    public abstract void collect(ConnectContext context, AnalyzeStatus analyzeStatus) throws Exception;

    protected void checkCancelled(AnalyzeStatus analyzeStatus) throws DdlException {
        if (analyzeStatus != null && GlobalStateMgr.getCurrentState().getAnalyzeMgr()
                .isAnalyzeCancelled(analyzeStatus.getId())) {
            throw new DdlException("USER_CANCEL: kill analyze");
        }
    }

    public String getCatalogName() {
        return InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME;
    }

    public Database getDb() {
        return db;
    }

    public Table getTable() {
        return table;
    }

    public List<Type> getColumnTypes() {
        return columnTypes;
    }

    public List<String> getColumnNames() {
        return columnNames;
    }

    public StatsConstants.AnalyzeType getAnalyzeType() {
        return analyzeType;
    }

    public StatsConstants.ScheduleType getScheduleType() {
        return scheduleType;
    }

    public Map<String, String> getProperties() {
        return properties;
    }

    public boolean isAnalyzeTable() {
        return CollectionUtils.isEmpty(columnNames);
    }

    public void setPriority(Priority priority) {
        this.priority = priority;
    }

    public Priority getPriority() {
        return this.priority;
    }

    public boolean isMultiColumnStatsJob() {
        return !statisticsTypes.isEmpty();
    }

    public List<StatisticsType> getStatisticsTypes() {
        return statisticsTypes;
    }

    public List<List<String>> getColumnGroups() {
        return columnGroups;
    }

    abstract String getName();

    protected void setDefaultSessionVariable(ConnectContext context) {
        SessionVariable sessionVariable = context.getSessionVariable();
        // Statistics collecting is not user-specific, which means response latency is not that important.
        // Normally, if the page cache is enabled, the page cache must be full. Page cache is used for query
        // acceleration, then page cache is better filled with the user's data.
        sessionVariable.setUsePageCache(false);
        sessionVariable.setEnableMaterializedViewRewrite(false);
    }

    public void setPartitionTabletRowCounts(com.google.common.collect.Table<Long, Long, Long> partitionTabletRowCounts) {
        this.partitionTabletRowCounts = partitionTabletRowCounts;
    }

    /**
     * Calculate remaining timeout for the analyze job and set it to the context.
     * The timeout is calculated based on the job start time and the configured total timeout.
     * Each SQL task should use the remaining time instead of the full timeout.
     *
     * @param context       The ConnectContext to set timeout
     * @param analyzeStatus The AnalyzeStatus to get start time
     * @return The remaining timeout in seconds, or -1 if timeout has been exceeded
     */
    protected int calculateAndSetRemainingTimeout(ConnectContext context, AnalyzeStatus analyzeStatus)
            throws DdlException {
        LocalDateTime startTime = analyzeStatus.getStartTime();
        if (startTime == null) {
            // If start time is not set, use full timeout
            int timeout = (int) Config.statistic_collect_query_timeout;
            context.getSessionVariable().setQueryTimeoutS(timeout);
            context.getSessionVariable().setInsertTimeoutS(timeout);
            return timeout;
        }

        LocalDateTime now = LocalDateTime.now();
        Duration elapsed = Duration.between(startTime, now);
        long totalTimeoutSeconds = Config.statistic_collect_query_timeout;
        long remainingSeconds = totalTimeoutSeconds - elapsed.getSeconds();

        // Timeout exceeded
        if (remainingSeconds <= 0) {
            throw new DdlException("Analyze job timeout exceeded");
        }

        // Use remaining time, but not less than minimum
        context.getSessionVariable().setQueryTimeoutS((int) remainingSeconds);
        context.getSessionVariable().setInsertTimeoutS((int) remainingSeconds);
        return (int) remainingSeconds;
    }

    // True when the failure is a memory budget shared with other queries running out (see
    // SHARED_MEMORY_EXHAUSTED_MARKERS), which says nothing about the statement that hit it and will stop
    // being true on its own. A limit that belongs to the statement alone is not matched: a retry would
    // reproduce it exactly.
    static boolean isSharedMemoryExhausted(Throwable failure) {
        for (Throwable t = failure; t != null && t != t.getCause(); t = t.getCause()) {
            if (isSharedMemoryExhausted(t.getMessage())) {
                return true;
            }
        }
        return false;
    }

    static boolean isSharedMemoryExhausted(String errorMessage) {
        if (errorMessage == null) {
            return false;
        }
        for (String marker : SHARED_MEMORY_EXHAUSTED_MARKERS) {
            if (errorMessage.contains(marker)) {
                return true;
            }
        }
        return false;
    }

    /** How many times one statement may be retried while a shared memory budget is exhausted. */
    protected int maxSharedMemoryRetries() {
        return SHARED_MEMORY_RETRY_BACKOFF_MS.length;
    }

    // Overridable so tests do not have to sleep through the real backoff.
    protected long retryBackoffMillis(int attempt) {
        return SHARED_MEMORY_RETRY_BACKOFF_MS[Math.min(attempt, SHARED_MEMORY_RETRY_BACKOFF_MS.length - 1)];
    }

    /**
     * Waits for a backend to free memory, and reports whether the job could still afford to. Returns false
     * without sleeping once the job has used up its waiting budget (see sharedMemoryBackoffSpentMs), which
     * the caller should treat as "stop retrying and let this statement fail".
     */
    protected boolean awaitBackendMemory(long backoffMs) throws InterruptedException {
        long budgetMs = Config.connector_table_analyze_memory_backoff_budget_second * 1000L;
        if (budgetMs > 0 && sharedMemoryBackoffSpentMs + backoffMs > budgetMs) {
            LOG.warn("[ExternalStats] memory backoff budget exhausted, no longer waiting | spentMs={} budgetMs={} " +
                    "job={}", sharedMemoryBackoffSpentMs, budgetMs, this);
            return false;
        }
        Thread.sleep(backoffMs);
        sharedMemoryBackoffSpentMs += backoffMs;
        return true;
    }

    @VisibleForTesting
    long getSharedMemoryBackoffSpentMs() {
        return sharedMemoryBackoffSpentMs;
    }

    protected void collectStatisticSync(String sql, ConnectContext context, AnalyzeStatus analyzeStatus)
            throws Exception {
        collectStatisticSync(
                () -> SqlParser.parseOneWithStarRocksDialect(sql, context.getSessionVariable()),
                context, analyzeStatus);
    }

    protected void collectStatisticSync(Supplier<StatementBase> statementSupplier, ConnectContext context,
                                        AnalyzeStatus analyzeStatus) throws Exception {
        int count = 0;
        int maxRetryTimes = 5;
        do {
            checkCancelled(analyzeStatus);
            // Calculate and set remaining timeout for this SQL task
            calculateAndSetRemainingTimeout(context, analyzeStatus);

            StatementBase statement = statementSupplier.get();
            String sql = statement.getOrigStmt().getOrigStmt();
            context.setQueryId(UUIDUtil.genUUID());
            LOG.debug("statistics collect sql : {}", sql);
            if (Config.enable_print_sql) {
                LOG.info("Begin to execute sql, type: Statistics collect，query id:{}, sql:{}", context.getQueryId(), sql);
            }
            Stopwatch watch = Stopwatch.createStarted();
            StmtExecutor executor = StmtExecutor.newInternalExecutor(context, statement);

            // set default session variables for stats context
            setDefaultSessionVariable(context);

            context.setExecutor(executor);
            context.setStartTime();
            executor.execute();

            checkCancelled(analyzeStatus);
            if (context.getState().getStateType() == QueryState.MysqlStateType.ERR) {
                LOG.warn("Statistics collect fail | Error Message [{}] | {} | SQL [{}]",
                        context.getState().getErrorMessage(), DebugUtil.printId(context.getQueryId()), sql);
                if (StringUtils.containsIgnoreCase(context.getState().getErrorMessage(), TOO_MANY_VERSIONS_MARKER)) {
                    Thread.sleep(Config.statistic_collect_too_many_version_sleep);
                    count++;
                } else {
                    throw new DdlException(context.getState().getErrorMessage());
                }
            } else {
                AuditInternalLog.handleInternalLog(AuditInternalLog.InternalType.QUERY, DebugUtil.printId(context.getQueryId()),
                        sql, watch);
                return;
            }
        } while (count < maxRetryTimes);

        throw new DdlException(context.getState().getErrorMessage());
    }

    protected List<TStatisticData> queryStatisticSync(
            String sql, ConnectContext context, AnalyzeStatus analyzeStatus) throws DdlException {
        checkCancelled(analyzeStatus);
        calculateAndSetRemainingTimeout(context, analyzeStatus);
        setDefaultSessionVariable(context);
        return new StatisticExecutor().executeStatisticDQL(context, sql);
    }

    protected String getMinMaxFunction(Type columnType, String name, boolean isMax) {
        String fn = isMax ? "MAX" : "MIN";
        if (columnType.getPrimitiveType().isCharFamily()) {
            fn = fn + "(LEFT(" + name + ", 200))";
        } else {
            fn = fn + "(" + name + ")";
        }
        fn = "IFNULL(" + fn + ", '')";
        return fn;
    }

    protected static String build(VelocityContext context, String template) {
        StringWriter sw = new StringWriter();
        DEFAULT_VELOCITY_ENGINE.evaluate(context, sw, "", template);
        return sw.toString();
    }

    // Histogram buckets of String/char-family columns are not used in the optimizer currently, so skip the
    // histogram() bucket aggregate for them and store only MCVs.
    protected static boolean shouldSkipHistogramBuckets(Type columnType) {
        return columnType.getPrimitiveType().isCharFamily();
    }

    public static Expr hllDeserialize(byte[] hll) {
        String str = new String(hll, StandardCharsets.UTF_8);
        Function unhex = ExprUtils.getBuiltinFunction("unhex", new Type[] {VarcharType.VARCHAR},
                Function.CompareMode.IS_IDENTICAL);

        FunctionCallExpr unhexExpr = new FunctionCallExpr("unhex", Lists.newArrayList(new StringLiteral(str)));
        unhexExpr.setFn(unhex);
        unhexExpr.setType(unhex.getReturnType());

        Function fn = ExprUtils.getBuiltinFunction("hll_deserialize", new Type[] {VarcharType.VARCHAR},
                Function.CompareMode.IS_IDENTICAL);
        FunctionCallExpr fe = new FunctionCallExpr("hll_deserialize", Lists.newArrayList(unhexExpr));
        fe.setFn(fn);
        fe.setType(fn.getReturnType());
        return fe;
    }

    public static Expr nowFn() {
        Function fn = ExprUtils.getBuiltinFunction(FunctionSet.NOW, new Type[] {}, Function.CompareMode.IS_IDENTICAL);
        FunctionCallExpr fe = new FunctionCallExpr("now", Lists.newArrayList());
        fe.setType(fn.getReturnType());
        return fe;
    }

    public static String fullAnalyzeGetDataSize(String columnName, Type columnType) {
        if (columnType.getPrimitiveType().isCharFamily()) {
            return "IFNULL(SUM(CHAR_LENGTH(" + columnName + ")), 0)";
        }
        long typeSize = columnType.getTypeSize();
        return "COUNT(1) * " + typeSize;
    }

    @Override
    public String toString() {
        final StringBuilder sb = new StringBuilder("StatisticsCollectJob{");
        sb.append("type=").append(analyzeType);
        sb.append(", scheduleType=").append(scheduleType);
        sb.append(", db=").append(db);
        sb.append(", table=").append(table);
        sb.append(", columnNames=").append(columnNames);
        sb.append(", properties=").append(properties);
        sb.append('}');
        return sb.toString();
    }

    public static class Priority implements Comparable<Priority> {
        public LocalDateTime tableUpdateTime;
        public LocalDateTime statsUpdateTime;
        public double healthy;

        public Priority(LocalDateTime tableUpdateTime, LocalDateTime statsUpdateTime, double healthy) {
            this.tableUpdateTime = tableUpdateTime;
            this.statsUpdateTime = statsUpdateTime;
            this.healthy = healthy;
        }

        public long statsStaleness() {
            if (statsUpdateTime != LocalDateTime.MIN) {
                Duration gap = Duration.between(statsUpdateTime, tableUpdateTime);
                // If the tableUpdate < statsUpdate, the duration can be a negative value, so normalize it to 0
                return Math.max(0, gap.getSeconds());
            } else {
                Duration gap = Duration.between(tableUpdateTime, LocalDateTime.now());
                return Math.max(0, gap.getSeconds()) + 3600;
            }
        }

        @Override
        public int compareTo(@NotNull Priority o) {
            // Lower health means higher priority
            if (healthy != o.healthy) {
                return Double.compare(healthy, o.healthy);
            }
            // Higher staleness means higher priority
            return Long.compare(o.statsStaleness(), statsStaleness());
        }
    }

    public static class ComparatorWithPriority
            implements Comparator<StatisticsCollectJob> {

        @Override
        public int compare(StatisticsCollectJob o1, StatisticsCollectJob o2) {
            if (o1.getPriority() != null && o2.getPriority() != null) {
                return o1.getPriority().compareTo(o2.getPriority());
            }
            return 0;
        }
    }
}
