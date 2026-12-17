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

import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.common.hash.HashFunction;
import com.google.common.hash.Hashing;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.connector.ConnectorPartitionTraits;
import com.starrocks.connector.PartitionInfo;
import com.starrocks.connector.PartitionUtil;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.hive.HiveMetaClient;
import com.starrocks.connector.iceberg.IcebergApiConverter;
import com.starrocks.connector.iceberg.IcebergPartitionTransform;
import com.starrocks.connector.iceberg.IcebergPartitionUtils;
import com.starrocks.connector.iceberg.Partition;
import com.starrocks.connector.paimon.PaimonMetadata;
import com.starrocks.connector.partitiontraits.IcebergPartitionTraits;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.QueryState;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.ColumnDef;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.OriginStatement;
import com.starrocks.sql.ast.QualifiedName;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.ast.ValuesRelation;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.thrift.TStatisticData;
import com.starrocks.type.IntegerType;
import com.starrocks.type.Type;
import org.apache.commons.lang.StringEscapeUtils;
import org.apache.commons.lang.StringUtils;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.velocity.VelocityContext;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static com.starrocks.connector.PartitionUtil.ICEBERG_DEFAULT_PARTITION;
import static com.starrocks.statistic.StatsConstants.EXTERNAL_FULL_STATISTICS_TABLE_NAME;

public class ExternalFullStatisticsCollectJob extends StatisticsCollectJob {
    private static final Logger LOG = LogManager.getLogger(ExternalFullStatisticsCollectJob.class);

    // Per-partition CTE wrapper: the partition is read exactly once into base_cte_table and every per-column
    // aggregate branch reads from it, so a partition is scanned once instead of once per column. Requires CTE
    // reuse to be forced on in the collection session (see collect()); otherwise the optimizer may inline the
    // CTE and fall back to one scan per column.
    private static final String BATCH_FULL_STATISTIC_CTE_TEMPLATE =
            "WITH base_cte_table AS (SELECT $projection " +
            "FROM `$catalogName`.`$dbName`.`$tableName` WHERE $partitionPredicate) $unionSelects";

    // One statistics row per column, reading from the shared CTE instead of re-scanning the physical table.
    // The output schema is identical to the previous per-(partition, column) query, so result parsing is
    // unchanged.
    private static final String BATCH_FULL_STATISTIC_SELECT_TEMPLATE = "SELECT cast($version as INT)" +
            ", '$partitionNameStr'" + // VARCHAR
            ", '$columnNameStr'" + // VARCHAR
            ", cast(COUNT(1) as BIGINT)" + // BIGINT
            ", cast($dataSize as BIGINT)" + // BIGINT
            ", $hllFunction" + // VARBINARY
            ", cast($countNullFunction as BIGINT)" + // BIGINT
            ", $maxFunction" + // VARCHAR
            ", $minFunction " + // VARCHAR
            " FROM base_cte_table";

    private final String catalogName;
    protected List<String> partitionNames;
    private final List<String> sqlBuffer = Lists.newArrayList();
    private final List<List<Expr>> rowsBuffer = Lists.newArrayList();
    // Per-partition total row count from connector metadata (Iceberg PARTITIONS table), used to extrapolate a
    // bounded-cost truncated sample back to the full partition. Empty when no scan budget is active or the
    // connector cannot supply per-partition row counts - then statistics are stored as raw sample values.
    private Map<String, Long> partitionTotalRowCounts = Collections.emptyMap();
    // Skip collecting statistics for default partition in iceberg table,
    // because we can not generate partition predicates for it.
    private static final Set<String> DO_NOT_COLLECT_PARTITIONS = Set.of(ICEBERG_DEFAULT_PARTITION);

    // Conservative mirror of BE's primary_key_limit_size default (be/src/common/config.h) and its
    // per-field VARCHAR encoding overhead, used only to decide whether to log a warning below -
    // table_uuid is always hashed (StatisticUtils.hashTableUuidForPkStorage) regardless of this
    // estimate, so an inaccurate guess here never causes a correctness problem.
    private static final int EXTERNAL_STATS_PK_LIMIT_ESTIMATE = 128;
    private static final int PK_FIELD_OVERHEAD_ESTIMATE = 12;

    // Below this many queries a partial result is not worth keeping: each partition is too large a share of
    // the table for the surviving ones to represent it. Same threshold as the internal-table path
    // (FullStatisticsCollectJob#collect).
    private static final int MIN_TASKS_TO_TOLERATE_FAILURE = 100;

    // Backend-wide memory exhaustion is transient, so a rejected collection query is retried after a pause
    // instead of being counted as a failed partition. Short first, since the spike that prompted this cleared
    // in about a second; the later steps cover a longer-running neighbour without pinning the job to a
    // backend that is genuinely saturated - once these are exhausted the query counts as failed and the usual
    // tolerance rules apply.
    private static final long[] PROCESS_MEMORY_RETRY_BACKOFF_MS = {10_000L, 30_000L};

    // Tolerating a failed query means the rows this job writes cover fewer partitions than it set out to
    // scan, so what actually landed has to be recorded per column rather than assumed to be `partitionNames`
    // (see ColumnStatsMeta#sampledPartitionsHashValue, which is the denominator every SAMPLE row count is
    // extrapolated by). Tracked per column, not per partition, because one partition is scanned by several
    // column-group queries (see buildCollectSQLList) that can fail independently: a partition whose
    // second group failed still has durable, correct rows for the first group's columns and must stay in
    // those columns' denominator.
    private final Map<String, Set<String>> collectedPartitionsByColumn = Maps.newHashMap();
    private long failedSQLNum = 0;
    private long totalSQLNum = 0;
    private Exception lastFailure = null;

    // One CTE query plus the (partition, columns) it collects, so a failed query can be attributed to exactly
    // the statistics it failed to produce. Carrying the SQL alone loses that - the partition and columns are
    // only recoverable by parsing the text back out.
    protected static final class CollectTask {
        private final String partitionName;
        private final List<String> columnNames;
        private final String sql;
        private final int scanBranchCount;

        CollectTask(String partitionName, List<String> columnNames, String sql) {
<<<<<<< HEAD
            this.partitionName = partitionName;
=======
            this(Collections.singletonList(partitionName), columnNames, sql, 0);
        }

        CollectTask(String partitionName, List<String> columnNames, String sql, int scanBranchCount) {
            this(Collections.singletonList(partitionName), columnNames, sql, scanBranchCount);
        }

        CollectTask(List<String> partitionNames, List<String> columnNames, String sql) {
            this(partitionNames, columnNames, sql, 0);
        }

        CollectTask(List<String> partitionNames, List<String> columnNames, String sql, int scanBranchCount) {
            this.partitionNames = partitionNames;
>>>>>>> e8c5909 ([BugFix] Split external ANALYZE columns into parallel scan branches (#87300))
            this.columnNames = columnNames;
            this.sql = sql;
            this.scanBranchCount = scanBranchCount;
        }

        public String getPartitionName() {
            return partitionName;
        }

        public List<String> getColumnNames() {
            return columnNames;
        }

        public String getSql() {
            return sql;
        }

        public int getScanBranchCount() {
            return scanBranchCount;
        }

        public boolean hasScanBranches() {
            return scanBranchCount > 1;
        }

        // The query is the whole content of a task; partition and columns are just its key. Rendering only
        // the SQL keeps a list of tasks readable as the query list it stands in for.
        @Override
        public String toString() {
            return sql;
        }
    }

    public ExternalFullStatisticsCollectJob(String catalogName, Database db, Table table, List<String> partitionNames,
                                            List<String> columnNames, List<Type> columnTypes,
                                            StatsConstants.AnalyzeType type, StatsConstants.ScheduleType scheduleType,
                                            Map<String, String> properties) {
        super(db, table, columnNames, columnTypes, type, scheduleType, properties);
        this.catalogName = catalogName;
        this.partitionNames = partitionNames;
    }

    @Override
    public String getCatalogName() {
        return catalogName;
    }

    public List<String> getPartitionNames() {
        return partitionNames;
    }

    @Override
    public String getName() {
        return "ExternalFull";
    }

    @Override
    public void collect(ConnectContext context, AnalyzeStatus analyzeStatus) throws Exception {
        long startMs = System.currentTimeMillis();
        long jobId = analyzeStatus.getId();
        LOG.info("[ExternalStats] collect start | jobId={} catalog={} db={} table={} partitions={} columns={}",
                jobId, catalogName, db.getOriginName(), table.getName(),
                partitionNames.size(), columnNames.size());
        logIfRawKeyWouldExceedPkLimit(jobId);

        // Bounded-cost scan budgets (design 2.4): resolve per-statement PROPERTIES over global Config, then
        // stash on the session variable so every statistics scan this job triggers inherits them via the
        // normal query path (read back in IcebergScanNode). Restored in the finally block. All three <= 0
        // leaves early stop disabled, i.e. the pre-existing full-scan behavior.
        SessionVariable sessionVariable = context.getSessionVariable();
        long savedScanBytesCap = sessionVariable.getExternalStatsScanBytesCap();
        long savedScanFilesCap = sessionVariable.getExternalStatsScanFilesCap();
        long savedScanRowsCap = sessionVariable.getExternalStatsScanRowsCap();
        // Saved so the forced CTE-reuse settings (set below, restored in finally) do not leak to a reused context.
        boolean savedCboCteReuse = sessionVariable.isCboCteReuse();
        double savedCboCteReuseRatio = sessionVariable.getCboCTERuseRatio();
        int savedCboCteMaxLimit = sessionVariable.getCboCTEMaxLimit();
        long scanBytesCap = resolveScanCap(StatsConstants.EXTERNAL_ANALYZE_SCAN_BYTES_CAP,
                Config.connector_table_analyze_scan_bytes_cap, jobId);
        long scanFilesCap = resolveScanCap(StatsConstants.EXTERNAL_ANALYZE_SCAN_FILES_CAP,
                Config.connector_table_analyze_scan_files_cap, jobId);
        long scanRowsCap = resolveScanCap(StatsConstants.EXTERNAL_ANALYZE_SCAN_ROWS_CAP,
                Config.connector_table_analyze_scan_rows_cap, jobId);
        // Fetch per-partition totals up front so a budget-truncated sample can be extrapolated back to the
        // full partition (see scaleStatisticData). Cheap: one PARTITIONS metadata scan, and only when a
        // budget is actually active.
        partitionTotalRowCounts = buildPartitionTotalRowCounts(scanBytesCap, scanFilesCap, scanRowsCap, jobId);

        Map<String, String> extendedInfo = new LinkedHashMap<>();
        extendedInfo.put("table_format", table.getType().name().toLowerCase(Locale.ROOT));
        extendedInfo.put("partition_count", String.valueOf(partitionNames.size()));
        extendedInfo.put("column_count", String.valueOf(columnNames.size()));
        // Surface the resolved scan budgets so operators can see, in SHOW ANALYZE STATUS, whether a run was
        // bounded-cost and with what caps (the lightweight observability of design 2.7).
        extendedInfo.put(StatsConstants.EXTERNAL_ANALYZE_SCAN_BYTES_CAP, String.valueOf(scanBytesCap));
        extendedInfo.put(StatsConstants.EXTERNAL_ANALYZE_SCAN_FILES_CAP, String.valueOf(scanFilesCap));
        extendedInfo.put(StatsConstants.EXTERNAL_ANALYZE_SCAN_ROWS_CAP, String.valueOf(scanRowsCap));
        extendedInfo.putAll(table.getStatsCollectMetadata());

        // Merge into the existing properties map so it surfaces via the Properties column of
        // SHOW ANALYZE STATUS without introducing new columns.
        Map<String, String> mergedProperties = new LinkedHashMap<>();
        if (analyzeStatus.getProperties() != null) {
            mergedProperties.putAll(analyzeStatus.getProperties());
        }
        mergedProperties.putAll(extendedInfo);
        analyzeStatus.setProperties(mergedProperties);

        LOG.info("[ExternalStats] table info | jobId={} catalog={} db={} table={} {}",
                jobId, catalogName, db.getOriginName(), table.getName(), extendedInfo);

        sessionVariable.setExternalStatsScanBytesCap(scanBytesCap);
        sessionVariable.setExternalStatsScanFilesCap(scanFilesCap);
        sessionVariable.setExternalStatsScanRowsCap(scanRowsCap);
        LOG.info("[ExternalStats] scan budget | jobId={} catalog={} db={} table={} bytesCap={} filesCap={} rowsCap={}",
                jobId, catalogName, db.getOriginName(), table.getName(), scanBytesCap, scanFilesCap, scanRowsCap);

        // Each query wraps the read in a CTE (base_cte_table) shared by every column's aggregate branch. Force
        // CTE reuse (ratio 0 = reuse regardless of estimated cost) so the optimizer materializes a single scan
        // instead of inlining the CTE back into one scan per column.
        // NOTE: buildConnectContext() already forces this, but collectStatistics(resetWarehouse=true) - used by
        // the query-trigger and CREATE ANALYZE paths - switches warehouse right before collect(), which
        // re-clones the session variable from defaults; applyStatsSessionOverrides() re-applies the statistics
        // overrides there, including CTE reuse. Keep forcing here as the last write before collection SQL runs.
        sessionVariable.setCboCteReuse(true);
        sessionVariable.setCboCTERuseRatio(0);
        // Column scan branches create up to parallelism (P) CTEs in one query. The default cbo_cte_max_limit
        // (10) would inline every CTE past the limit once per consumer, turning a branch back into one scan
        // per column. Raise it just enough for this job's branch count and restore it in finally.
        int jobParallelism = Math.max(1, sessionVariable.getStatisticCollectParallelism());
        sessionVariable.setCboCTEMaxLimit(statsJobCteMaxLimit(savedCboCteMaxLimit, jobParallelism));

        String status = "SUCCESS";
        String failureReason = "";
        try {
            runCollectPhases(context, analyzeStatus, jobId);
        } catch (Exception e) {
            status = "FAILED";
            failureReason = e.getMessage();
            throw e;
        } finally {
            sessionVariable.setExternalStatsScanBytesCap(savedScanBytesCap);
            sessionVariable.setExternalStatsScanFilesCap(savedScanFilesCap);
            sessionVariable.setExternalStatsScanRowsCap(savedScanRowsCap);
            sessionVariable.setCboCteReuse(savedCboCteReuse);
            sessionVariable.setCboCTERuseRatio(savedCboCteReuseRatio);
<<<<<<< HEAD
=======
            sessionVariable.setCboCTEMaxLimit(savedCboCteMaxLimit);
            reportScanCoverage(analyzeStatus, jobId);
>>>>>>> e8c5909 ([BugFix] Split external ANALYZE columns into parallel scan branches (#87300))
            LOG.info("[ExternalStats] collect end | jobId={} catalog={} db={} table={} status={} " +
                            "durationMs={} partitions={} columns={} reason={}",
                    jobId, catalogName, db.getOriginName(), table.getName(),
                    status, System.currentTimeMillis() - startMs,
                    partitionNames.size(), columnNames.size(), failureReason);
        }
    }

    // Runs the job's collection SQL, then force-flushes the buffered rows, cleans up stale raw-keyed rows
    // and reports any tolerated failures on the job.
    protected void runCollectPhases(ConnectContext context, AnalyzeStatus analyzeStatus, long jobId) throws Exception {
        int parallelism = Math.max(1, context.getSessionVariable().getStatisticCollectParallelism());
        List<CollectTask> collectTasks = buildCollectSQLList(parallelism);
        totalSQLNum = collectTasks.size();
        executeCollectSQLList(collectTasks, context, analyzeStatus, 0, collectTasks.size(), parallelism);
        flushInsertStatisticsData(context, true);
        cleanupStaleRawKeyedRows(context, jobId);
        reportToleratedFailures(analyzeStatus, jobId);
    }

    // Runs every CTE query in `collectTasks` (in order), reporting progress as
    // finishedSQLNum / totalCollectSQL. Returns the updated finishedSQLNum.
    //
    // Each task is one self-contained CTE query for a (partition, column-group): all columns in the
    // group share a single partition scan. They cannot be merged (only one WITH per statement), so
    // each runs on its own. The collect parallelism drives per-query pipeline dop: a single query is
    // given dop = parallelism to use enough cpu cores.
    //
    // A single failing query does not abandon the rest of the job. One query covers one partition out of
    // possibly hundreds, and it can fail for reasons that have nothing to do with the data it reads - a
    // transient BE memory-limit rejection caused by unrelated concurrent queries is the case that prompted
    // this. Aborting there used to discard every already-collected partition too, because the buffered rows
    // are only force-flushed after the loop (see flushInsertStatisticsData). Failures are therefore
    // tolerated up to Config.statistic_full_statistics_failure_tolerance_ratio, mirroring the internal-table
    // path (FullStatisticsCollectJob#collect), and what actually got collected is recorded per column so the
    // committed ColumnStatsMeta describes the real coverage rather than the intended one.
    //
    // That budget counts queries, while a backend short of memory rejects them for as long as the shortage
    // lasts - so a spike would exhaust it in seconds no matter how large it is. Those rejections are waited
    // out rather than counted (see collectWithRetryOnProcessMemoryPressure); the budget is left for failures
    // that waiting cannot fix.
    //
    // Job-level conditions are not tolerated: a user KILL and an exhausted overall analyze deadline are
    // checked before every query and propagate, since neither is retryable and continuing would just
    // produce hundreds of identical failures.
    @VisibleForTesting
    static int pipelineDopForTask(int scanBranchCount, int parallelism, int branchDopLimit) {
        if (scanBranchCount <= 1) {
            return parallelism;
        }
        int budgetDop = Math.max(1, parallelism / scanBranchCount);
        return Math.min(budgetDop, Math.max(1, branchDopLimit));
    }

    protected long executeCollectSQLList(List<CollectTask> collectTasks, ConnectContext context,
                                         AnalyzeStatus analyzeStatus, long finishedSQLNum, long totalCollectSQL,
                                         int parallelism) throws Exception {
        for (CollectTask task : collectTasks) {
            checkCancelled(analyzeStatus);
            calculateAndSetRemainingTimeout(context, analyzeStatus);
            // Split the configured pipeline budget across the independent scan branches (same rule as the
            // old UNION-ALL tail: P / unionCount, at least 1), capped by the branch pipeline_dop config.
            // Single-scan tasks keep the full parallelism.
            context.getSessionVariable().setPipelineDop(pipelineDopForTask(task.getScanBranchCount(), parallelism,
                    Config.connector_table_analyze_branch_pipeline_dop_limit));

            Exception failure = collectWithRetryOnProcessMemoryPressure(task, context, analyzeStatus);
            if (failure != null) {
                failedSQLNum++;
                lastFailure = failure;
                LOG.warn("[ExternalStats] collect sql failed | jobId={} catalog={} db={} table={} partition={} " +
                                "columns={} failed={}/{}",
                        analyzeStatus.getId(), catalogName, db.getOriginName(), table.getName(),
                        task.getPartitionName(), task.getColumnNames(), failedSQLNum, totalCollectSQL, failure);

                if (totalCollectSQL < MIN_TASKS_TO_TOLERATE_FAILURE) {
                    // Too few queries for a partial result to be worth much: every partition carries a large
                    // share of the table, so losing one meaningfully distorts what is left.
                    throw failure;
                } else if (failedSQLNum > Config.statistic_full_statistics_failure_tolerance_ratio * totalCollectSQL) {
                    String message = String.format("collect statistic job failed due to too many failed tasks: " +
                            "%d/%d, the last failure is %s", failedSQLNum, totalCollectSQL, failure);
                    LOG.warn(message, failure);
                    throw new DdlException(message, failure);
                }
                continue;
            }

            // Only a query that returned marks its partition collected for the columns it covers. Partitions
            // that were never queried at all (see DO_NOT_COLLECT_PARTITIONS in buildCollectSQLList)
            // must not count either, which is why this is built up from executed tasks instead of subtracting
            // failures from the requested partition list.
            for (String columnName : task.getColumnNames()) {
                collectedPartitionsByColumn.computeIfAbsent(columnName, k -> Sets.newLinkedHashSet())
                        .add(task.getPartitionName());
            }

            // Write out what has accumulated, now that this partition is on the record as collected. A
            // failure here is not this partition's fault and is not tolerated as one: the buffer spans many
            // partitions, so losing it is a job-level problem. flushInsertStatisticsData retries the
            // transient causes itself and keeps the buffer until a write succeeds.
            flushInsertStatisticsData(context, false);

            finishedSQLNum++;
            analyzeStatus.setProgress(finishedSQLNum * 100 / totalCollectSQL);
            GlobalStateMgr.getCurrentState().getAnalyzeMgr().replayAddAnalyzeStatus(analyzeStatus);
        }
        return finishedSQLNum;
    }

    // Runs one collection query, waiting out a backend that is momentarily out of memory rather than counting
    // that against the job's failure budget. Returns null once the query succeeds, or the last exception when
    // it is not worth retrying.
    //
    // A statistics query is tiny - a bounded scan feeding constant-size sketches - so when the backend rejects
    // it for want of memory, it is because something else on that backend is using it all. The rejection
    // happens before the query reads anything, costs nothing, and stops being true as soon as the other query
    // finishes. Counting it as a failed partition is what turns a transient neighbour into lost statistics:
    // the rejections arrive back-to-back for as long as the memory spike lasts, so a job can burn its entire
    // failure budget inside a few seconds of one unrelated query's peak and abandon partitions it could have
    // collected moments later. Waiting is both cheap and, in the case this was written for, sufficient: the
    // spike lasted seconds, while the job's budget was gone in thirteen.
    //
    // Only process-wide exhaustion is retried. A query-level limit means this query is too big for its own
    // budget, which a retry would reproduce exactly; the distinction comes from the backend's own wording
    // (see MemTracker::err_msg in be/src/runtime/mem_tracker.cpp, which names the tracker that was exceeded).
    private Exception collectWithRetryOnProcessMemoryPressure(CollectTask task, ConnectContext context,
                                                              AnalyzeStatus analyzeStatus) throws Exception {
        for (int attempt = 0; ; attempt++) {
            try {
                collectStatisticSync(task.getSql(), context, analyzeStatus);
                return null;
            } catch (Exception e) {
                // A KILL, or the overall analyze deadline running out, can land while a query is in flight,
                // where it surfaces as that query's failure. Re-check both here: the pre-query checks in the
                // caller would otherwise never see it if this was the last query, and the job would report
                // success. They also bound the total time spent retrying.
                checkCancelled(analyzeStatus);
                calculateAndSetRemainingTimeout(context, analyzeStatus);

                if (attempt >= PROCESS_MEMORY_RETRY_BACKOFF_MS.length || !isProcessMemoryExhausted(e)) {
                    return e;
                }
                long backoffMs = retryBackoffMillis(attempt);
                LOG.info("[ExternalStats] backend out of memory, retrying | jobId={} catalog={} db={} table={} " +
                                "partition={} attempt={} backoffMs={}",
                        analyzeStatus.getId(), catalogName, db.getOriginName(), table.getName(),
                        task.getPartitionName(), attempt + 1, backoffMs);
                Thread.sleep(backoffMs);
            }
        }
    }

    // Overridable so tests do not have to sleep through the real backoff.
    protected long retryBackoffMillis(int attempt) {
        return PROCESS_MEMORY_RETRY_BACKOFF_MS[attempt];
    }

    // True when the failure is the backend as a whole running out of memory, which says nothing about this
    // query and will stop being true on its own.
    static boolean isProcessMemoryExhausted(Throwable failure) {
        for (Throwable t = failure; t != null && t != t.getCause(); t = t.getCause()) {
            if (t.getMessage() != null && t.getMessage().contains(PROCESS_MEMORY_EXHAUSTED_MARKER)) {
                return true;
            }
        }
        return false;
    }

    // Records a tolerated partial failure on the job so it is visible in SHOW ANALYZE STATUS. The job still
    // finishes: its rows are durable and the metadata committed for them describes their real coverage
    // (see getCollectedPartitionsHashByColumn), so the result is usable - just built on fewer partitions
    // than requested. Mirrors FullStatisticsCollectJob#collect.
    protected void reportToleratedFailures(AnalyzeStatus analyzeStatus, long jobId) {
        if (lastFailure == null) {
            return;
        }
        String message = String.format("collect statistic job partially failed but tolerated %d/%d, " +
                "last error is %s", failedSQLNum, totalSQLNum, lastFailure);
        analyzeStatus.setReason(message);
        LOG.warn("[ExternalStats] partial collect tolerated | jobId={} catalog={} db={} table={} failed={}/{} " +
                        "coverage={}", jobId, catalogName, db.getOriginName(), table.getName(),
                failedSQLNum, totalSQLNum, describeCoverage());
    }

    // Per-column "collected partitions / requested partitions", for logging only.
    private String describeCoverage() {
        return columnNames.stream()
                .map(c -> c + "=" + collectedPartitionsByColumn.getOrDefault(c, Collections.emptySet()).size())
                .collect(Collectors.joining(",", "[", "]/" + partitionNames.size()));
    }

    // True when at least one collection query failed and was tolerated. The job's results are still
    // committed, but only against the partitions that were actually collected.
    public boolean hasToleratedFailures() {
        return lastFailure != null;
    }

    // The partitions this job actually collected, per column, hashed the same way ColumnStatsMeta stores
    // them. Only meaningful after the job has run; a column absent from the map collected nothing and must
    // not have metadata committed for it at all (its rows cover an unknown - possibly empty - set of
    // partitions, and a zero denominator cannot scale anything).
    public Map<String, Set<Long>> getCollectedPartitionsHashByColumn() {
        Map<String, Set<Long>> result = Maps.newHashMap();
        collectedPartitionsByColumn.forEach((column, partitions) -> result.put(column, hashPartitionNames(partitions)));
        return result;
    }

    // How many partitions this job set out to collect, i.e. the denominator its coverage is measured
    // against. Partitions that are deliberately never queried (see DO_NOT_COLLECT_PARTITIONS) are not part
    // of it, so a job that skipped them is not treated as having lost coverage.
    public int getRequestedPartitionCount() {
        return (int) partitionNames.stream().filter(p -> !DO_NOT_COLLECT_PARTITIONS.contains(p)).count();
    }

    protected static Set<Long> hashPartitionNames(Collection<String> partitions) {
        HashFunction hashFunction = Hashing.murmur3_128();
        Set<Long> hashes = new LinkedHashSet<>();
        for (String partition : partitions) {
            hashes.add(hashFunction.hashUnencodedChars(partition).asLong());
        }
        return hashes;
    }

    // Resolves a scan cap: an explicit ANALYZE ... PROPERTIES value wins over the global Config default;
    // an absent or unparseable property falls back to the Config value. <= 0 means the dimension is unlimited.
    private long resolveScanCap(String propertyKey, long configDefault, long jobId) {
        if (properties != null && properties.containsKey(propertyKey)) {
            String raw = properties.get(propertyKey);
            try {
                return Long.parseLong(raw.trim());
            } catch (NumberFormatException e) {
                LOG.warn("[ExternalStats] invalid scan cap property | jobId={} key={} value={} fallbackConfig={}",
                        jobId, propertyKey, raw, configDefault);
            }
        }
        return configDefault;
    }

    // Fetches the total row count of each collected partition from connector metadata, so a budget-truncated
    // sample can be extrapolated back to the full partition. Only meaningful when a budget is active and the
    // connector exposes exact per-partition row counts cheaply - currently Iceberg (PARTITIONS metadata table).
    // Other connectors / no-budget runs return empty, and statistics are then stored as raw sample values.
    private Map<String, Long> buildPartitionTotalRowCounts(long bytesCap, long filesCap, long rowsCap, long jobId) {
        boolean budgetActive = bytesCap > 0 || filesCap > 0 || rowsCap > 0;
        if (!budgetActive) {
            return Collections.emptyMap();
        }
        try {
            // Connector-agnostic: each PartitionTraits decides whether it can supply per-partition totals
            // (Iceberg does via the PARTITIONS metadata table; others return empty -> no extrapolation).
            return ConnectorPartitionTraits.build(table).getPartitionRowCounts(partitionNames);
        } catch (Exception e) {
            // Never fail collection over missing extrapolation input: fall back to raw sample values.
            LOG.warn("[ExternalStats] failed to fetch partition row counts for extrapolation | jobId={} " +
                    "catalog={} db={} table={}", jobId, catalogName, db.getOriginName(), table.getName(), e);
            return Collections.emptyMap();
        }
    }

    // Extrapolates one (partition, column) statistics row from the scanned sample to the full partition when
    // the bounded-cost scan truncated it. row_count is set to the exact metadata total; null_count and
    // data_size scale by (total / sample) so the derived null-fraction and average-row-size (consumed as
    // ratios against row_count) stay correct. NDV (the HLL sketch) is NOT scaled - it cannot be cheaply
    // extrapolated, so it remains a sample undercount (documented degradation). No-op when the partition was
    // not truncated (sample >= total) or its total is unknown.
    private ScaledStats scaleStatisticData(TStatisticData data) {
        return extrapolate(data.getRowCount(), data.getNullCount(), (long) data.getDataSize(),
                partitionTotalRowCounts.get(data.getPartitionName()));
    }

    // Package-private for unit testing. Extrapolates one row's (rowCount, nullCount, dataSize) to the full
    // partition when the sample was truncated (totalRows > sample rowCount); otherwise returns values as-is.
    static ScaledStats extrapolate(long rowCount, long nullCount, long dataSize, Long totalRows) {
        if (totalRows != null && rowCount > 0 && totalRows > rowCount) {
            double scale = (double) totalRows / rowCount;
            nullCount = Math.min(totalRows, Math.round(nullCount * scale));
            dataSize = Math.round(dataSize * scale);
            rowCount = totalRows;
        }
        return new ScaledStats(rowCount, nullCount, dataSize);
    }

    // Holder for the extrapolated (or pass-through) statistics values of one collected row.
    static final class ScaledStats {
        final long rowCount;
        final long nullCount;
        final long dataSize;

        ScaledStats(long rowCount, long nullCount, long dataSize) {
            this.rowCount = rowCount;
            this.nullCount = nullCount;
            this.dataSize = dataSize;
        }
    }

    // table_uuid is always hashed for storage (StatisticUtils.hashTableUuidForPkStorage), so this
    // never affects correctness. It's a diagnostic-only warning to confirm which tables actually
    // would have hit "primary key size exceed the limit" pre-hashing (e.g. long Iceberg
    // catalog/db/table names combined with long partition_name values, see the Demandbase case).
    private void logIfRawKeyWouldExceedPkLimit(long jobId) {
        String rawTableUuid = table.getUUID();
        int maxPartitionNameLen = partitionNames.stream().mapToInt(String::length).max().orElse(0);
        int maxColumnNameLen = columnNames.stream().mapToInt(String::length).max().orElse(0);
        int estimatedRawPkLen = rawTableUuid.length() + maxPartitionNameLen + maxColumnNameLen + PK_FIELD_OVERHEAD_ESTIMATE;
        if (estimatedRawPkLen > EXTERNAL_STATS_PK_LIMIT_ESTIMATE) {
            LOG.warn("[ExternalStats] table_uuid hashed | jobId={} catalog={} db={} table={} rawTableUuidLen={} " +
                            "maxPartitionNameLen={} maxColumnNameLen={} estimatedRawPkLen={} limitEstimate={}",
                    jobId, catalogName, db.getOriginName(), table.getName(), rawTableUuid.length(),
                    maxPartitionNameLen, maxColumnNameLen, estimatedRawPkLen, EXTERNAL_STATS_PK_LIMIT_ESTIMATE);
        }
    }

    // Deletes the stale raw-keyed rows for exactly the (partition, column) pairs this job just
    // (re-)wrote under the hashed table_uuid. Purely storage hygiene: buildQueryExternalFullStatisticsSQL
    // dedups by (partition_name, column_name, latest update_time) internally, so a lingering stale
    // row is never double-counted even if this cleanup fails - it just wastes a bit of space until
    // the next collection retries it. Best-effort: must never fail a job whose actual stats write
    // already succeeded.
    protected void cleanupStaleRawKeyedRows(ConnectContext context, long jobId) {
        if (isAnalyzeCancelled(jobId)) {
            return;
        }
        String rawTableUuid = table.getUUID();
        boolean ok = new StatisticExecutor().dropExternalStatRawPartitions(context, rawTableUuid, partitionNames, columnNames);
        if (!ok) {
            LOG.warn("[ExternalStats] failed to clean up stale raw-keyed rows | jobId={} catalog={} db={} table={}",
                    jobId, catalogName, db.getOriginName(), table.getName());
        }
    }

    private static boolean isAnalyzeCancelled(long jobId) {
        return GlobalStateMgr.getCurrentState().getAnalyzeMgr().isAnalyzeCancelled(jobId);
    }

    protected List<CollectTask> buildCollectSQLList(int parallelism) {
        // Collect a partition in a single scan by wrapping the read in a CTE (base_cte_table) shared by every
        // column's aggregate branch. Columns are split into groups so a wide table does not build one CTE
        // multicast to hundreds of consumers (inflating query/plan size and the memory held for the
        // materialized partition); each group scans the partition once, so total scans are
        // partitions x ceil(columns / columnsPerScan). The group size mirrors the internal sample path
        // (ColumnSampleManager.splitPrimitiveTypeStats): max(2, statistic_collect_parallelism), i.e. at least
        // two columns share a scan. Each group is a self-contained CTE query and two CTE queries cannot be
        // UNION ALL'd (one WITH per statement), so each group is its own task; parallelism only sets
        // per-query pipeline dop in the execute loop.
        int columnsPerScan = Math.max(2, parallelism);
        List<CollectTask> tasks = new ArrayList<>();
        for (String partitionName : partitionNames) {
            if (DO_NOT_COLLECT_PARTITIONS.contains(partitionName)) {
                LOG.info("Skip collect full statistics for partition: {} in table: {}",
                        partitionName, table.getName());
                continue;
            }
<<<<<<< HEAD
            for (int start = 0; start < columnNames.size(); start += columnsPerScan) {
                int end = Math.min(columnNames.size(), start + columnsPerScan);
                tasks.add(new CollectTask(partitionName, Lists.newArrayList(columnNames.subList(start, end)),
                        buildPartitionCTESQL(table, partitionName, start, end)));
=======
            for (int start = 0; start < scanColumnNames.size(); start += columnsPerScan) {
                int end = Math.min(scanColumnNames.size(), start + columnsPerScan);
                List<String> batchColumnNames = scanColumnNames.subList(start, end);
                if (alreadyCollectedForEveryColumn(partitionName, batchColumnNames)) {
                    skippedResumedTasks++;
                    continue;
                }
                List<Type> batchColumnTypes = scanColumnTypes.subList(start, end);
                int branchWidth = singlePartitionBranchWidth(batchColumnNames.size(), parallelism);
                int branchCount = branchWidth > 0
                        ? (batchColumnNames.size() + branchWidth - 1) / branchWidth : 0;
                String sql;
                if (!useAggregateShape()) {
                    sql = buildPartitionCTESQL(table, partitionName, batchColumnNames, batchColumnTypes);
                } else if (branchWidth > 0) {
                    sql = buildColumnGroupedAggregateSQL(partitionName, batchColumnNames, batchColumnTypes,
                            branchWidth);
                } else if (collectsFileUnits()) {
                    sql = buildFileUnitAggregateSQL(table, partitionName, batchColumnNames, batchColumnTypes);
                } else {
                    sql = buildAggregateThenUnpivotSQL(table, List.of(partitionName), batchColumnNames,
                            batchColumnTypes);
                }
                tasks.add(new CollectTask(partitionName, Lists.newArrayList(batchColumnNames), sql, branchCount));
>>>>>>> e8c5909 ([BugFix] Split external ANALYZE columns into parallel scan branches (#87300))
            }
        }

        return tasks;
    }

    // Builds one CTE query that collects columns [startCol, endCol) of a single partition in a shared scan.
    private String buildPartitionCTESQL(Table table, String partitionName, int startCol, int endCol) {
        Collection<String> nullValues = resolveNullValues(table);
        String partitionPredicate = table.isUnPartitioned() ? "1=1" :
                Joiner.on(" AND ").join(generatePartitionPredicates(table, partitionName, nullValues));

        // CTE projection: only the columns in this group actually read by an aggregate (statable,
        // non-collection). Non-statable columns emit constant sketches and need nothing beyond COUNT(1).
        List<String> projection = new ArrayList<>();
        List<String> unionSelects = new ArrayList<>();
        for (int i = startCol; i < endCol; i++) {
            Type columnType = columnTypes.get(i);
            if (columnType.canStatistic() && !columnType.isCollectionType()) {
                projection.add(StatisticUtils.quoting(table, columnNames.get(i)));
            }
            unionSelects.add(buildColumnSelectFromCTE(table, partitionName, columnNames.get(i), columnType));
        }

        VelocityContext context = new VelocityContext();
        context.put("catalogName", this.catalogName);
        context.put("dbName", db.getOriginName());
        context.put("tableName", table.getName());
        context.put("projection", projection.isEmpty() ? "1" : Joiner.on(", ").join(projection));
        context.put("partitionPredicate", partitionPredicate);
        context.put("unionSelects", Joiner.on(" UNION ALL ").join(unionSelects));
        return build(context, BATCH_FULL_STATISTIC_CTE_TEMPLATE);
    }

    // Builds one statistics row (COUNT/dataSize/HLL/null-count/max/min) for a single column, reading from the
    // shared base_cte_table. The output columns match the legacy per-(partition, column) query verbatim.
<<<<<<< HEAD
=======
    // The six statistics values of one column, as aggregate expressions (same expressions and types as
    // BATCH_FULL_STATISTIC_SELECT_TEMPLATE).
    private List<String> columnAggregates(Table table, String columnName, Type columnType) {
        String quoted = StatisticUtils.quoting(table, columnName);
        List<String> aggregates = new ArrayList<>();
        aggregates.add("cast(COUNT(1) as BIGINT)");
        aggregates.add("cast(" + fullAnalyzeGetDataSize(quoted, columnType) + " as BIGINT)");
        if (!columnType.canStatistic() || columnType.isCollectionType()) {
            aggregates.add("hex(hll_serialize(hll_empty()))");
            aggregates.add("cast(0 as BIGINT)");
            aggregates.add("''");
            aggregates.add("''");
        } else {
            aggregates.add("hex(hll_serialize(IFNULL(hll_raw(" + quoted + "), hll_empty())))");
            aggregates.add("cast(COUNT(1) - COUNT(" + quoted + ") as BIGINT)");
            aggregates.add(getMinMaxFunction(columnType, quoted, true));
            aggregates.add(getMinMaxFunction(columnType, quoted, false));
        }
        return aggregates;
    }

    // A partition name as a SQL string literal. Iceberg names are taken as they are (a value with an apostrophe
    // is a valid name); other connectors use the normalized name, in which null values are spelled out.
    @VisibleForTesting
    static String partitionNameLiteral(Table table, String partitionName, Collection<String> nullValues) {
        String name = table.isIcebergTable() ? partitionName
                : PartitionUtil.normalizePartitionName(partitionName, table.getPartitionColumnNames(), nullValues);
        return "'" + StringEscapeUtils.escapeSql(name) + "'";
    }

    // Number of columns in one branch when a single partition is split into parallel aggregation branches.
    // No split at parallelism <= 1 (the single-agg query is the default path); otherwise the branch width is
    // ceil(columns / parallelism), raised to the configured minimum if one is set. The resulting number of
    // branches is therefore at most parallelism.
    @VisibleForTesting
    static int columnsPerBranch(int totalColumns, int parallelism, int configuredColumnsPerBranch) {
        if (totalColumns <= 1 || parallelism <= 1) {
            return Math.max(1, totalColumns);
        }
        int width = (totalColumns + parallelism - 1) / parallelism;
        if (configuredColumnsPerBranch > 0) {
            width = Math.max(width, configuredColumnsPerBranch);
        }
        return Math.min(totalColumns, Math.max(1, width));
    }

    // One query has at most parallelism column-group CTE branches; keep the CTE limit above that so the
    // optimizer does not inline branch CTEs past cbo_cte_max_limit (which would rescan per column).
    @VisibleForTesting
    static int statsJobCteMaxLimit(int currentLimit, int parallelism) {
        return Math.max(currentLimit, Math.max(1, parallelism) + 1);
    }

    // Returns the number of columns per independent scan branch for a single-partition aggregate-shape query,
    // or 0 when the query must keep the original single-scan shape. Splitting is limited to unbounded Iceberg
    // scans: when any scan cap is positive each branch would independently enumerate/sample files, and other
    // connectors (e.g. Paimon) cannot pin one snapshot across independently resolved table references.
    private int singlePartitionBranchWidth(int totalColumns, int parallelism) {
        if (!useAggregateShape() || !table.isIcebergTable() || collectsFileUnits()
                || resolvedScanRowsCap > 0 || resolvedScanFilesCap > 0 || resolvedScanBytesCap > 0) {
            return 0;
        }
        int width = columnsPerBranch(totalColumns, parallelism,
                Config.connector_table_analyze_columns_per_branch);
        return width < totalColumns ? width : 0;
    }

    private String buildColumnGroupedAggregateSQL(String partitionName, List<String> columns,
                                                  List<Type> columnTypes, int columnsPerBranch) {
        Collection<String> nullValues = resolveNullValues(table);
        String source = "`" + catalogName + "`.`" + db.getOriginName() + "`.`" + table.getName() + "`";
        String predicate = table.isUnPartitioned() ? "1=1" :
                Joiner.on(" AND ").join(generatePartitionPredicates(table, partitionName, nullValues));
        String from = source + " WHERE " + predicate;
        String nameExpr = partitionNameLiteral(table, partitionName, nullValues);

        List<String> cteDefs = new ArrayList<>();
        List<String> unionSelects = new ArrayList<>();
        int branch = 0;
        for (int start = 0; start < columns.size(); start += columnsPerBranch) {
            int end = Math.min(columns.size(), start + columnsPerBranch);
            String cteName = "agg_cte_" + branch;
            List<String> aggregates = new ArrayList<>();
            for (int i = start; i < end; i++) {
                int localIndex = i - start;
                List<String> columnAggregates = columnAggregates(table, columns.get(i), columnTypes.get(i));
                List<String> names = new ArrayList<>();
                for (int j = 0; j < columnAggregates.size(); j++) {
                    String name = "c" + localIndex + "_" + j;
                    aggregates.add(columnAggregates.get(j) + " AS " + name);
                    names.add(name);
                }
                unionSelects.add("SELECT cast(" + StatsConstants.STATISTIC_EXTERNAL_VERSION + " as INT), " + nameExpr
                        + ", '" + StringEscapeUtils.escapeSql(columns.get(i)) + "', "
                        + Joiner.on(", ").join(names) + " FROM " + cteName);
            }
            cteDefs.add(cteName + " AS (SELECT " + Joiner.on(", ").join(aggregates) + " FROM " + from + ")");
            branch++;
        }
        return "WITH " + Joiner.on(", ").join(cteDefs) + " "
                + Joiner.on(" UNION ALL ").join(unionSelects);
    }

    // Collects columns of one or more partitions with a single aggregation: every column's statistics come out
    // of one aggregate over one scan, one row per partition, and a UNION ALL over that small result turns
    // each row into the usual (partition, column) rows. Unlike the shared-scan CTE (buildPartitionCTESQL) the
    // scanned rows are not fanned out to one aggregation per column, which measured about 1.5-2x the BE CPU
    // for the same rows.
    private String buildAggregateThenUnpivotSQL(Table table, List<String> batchPartitions,
                                                List<String> batchColumnNames, List<Type> batchColumnTypes) {
        if (batchPartitions.size() == 1 && collectsFileUnits()) {
            return buildFileUnitAggregateSQL(table, batchPartitions.get(0), batchColumnNames, batchColumnTypes);
        }
        Collection<String> nullValues = resolveNullValues(table);
        String source = "`" + catalogName + "`.`" + db.getOriginName() + "`.`" + table.getName() + "`";
        String from;
        String keys = null;
        String nameExpr;
        if (batchPartitions.size() == 1) {
            String partitionName = batchPartitions.get(0);
            String predicate = table.isUnPartitioned() ? "1=1" :
                    Joiner.on(" AND ").join(generatePartitionPredicates(table, partitionName, nullValues));
            from = source + " WHERE " + predicate;
            nameExpr = partitionNameLiteral(table, partitionName, nullValues);
        } else {
            IcebergTable icebergTable = (IcebergTable) table;
            StringBuilder caseExpr = new StringBuilder("CASE");
            List<String> predicates = new ArrayList<>();
            for (String partitionName : batchPartitions) {
                String predicate = "(" + Joiner.on(" AND ").join(
                        generatePartitionPredicatesForIcebergTable(icebergTable, partitionName)) + ")";
                predicates.add(predicate);
                caseExpr.append(" WHEN ").append(predicate).append(" THEN '")
                        .append(StringEscapeUtils.escapeSql(partitionName)).append("'");
            }
            caseExpr.append(" END");
            String where = " WHERE " + Joiner.on(" OR ").join(predicates);
            List<String> keyColumns = identityKeyColumns(icebergTable, batchPartitions);
            if (keyColumns != null) {
                List<String> quotedKeys = new ArrayList<>();
                for (String keyColumn : keyColumns) {
                    quotedKeys.add(StatisticUtils.quoting(table, keyColumn));
                }
                keys = Joiner.on(", ").join(quotedKeys);
                from = source + where;
                nameExpr = caseExpr.toString();
            } else {
                // The CASE runs once per row here, so this is only for partitions that are not identity ones.
                keys = PARTITION_NAME_COLUMN;
                from = "(SELECT " + caseExpr + " AS " + PARTITION_NAME_COLUMN + ", * FROM " + source + where + ") t";
                nameExpr = PARTITION_NAME_COLUMN;
            }
        }

        List<String> aggregates = new ArrayList<>();
        List<String> unionSelects = new ArrayList<>();
        for (int i = 0; i < batchColumnNames.size(); i++) {
            List<String> columnAggregates = columnAggregates(table, batchColumnNames.get(i), batchColumnTypes.get(i));
            List<String> names = new ArrayList<>();
            for (int j = 0; j < columnAggregates.size(); j++) {
                String name = "c" + i + "_" + j;
                aggregates.add(columnAggregates.get(j) + " AS " + name);
                names.add(name);
            }
            unionSelects.add("SELECT cast(" + StatsConstants.STATISTIC_EXTERNAL_VERSION + " as INT), " + nameExpr
                    + ", '" + StringEscapeUtils.escapeSql(batchColumnNames.get(i)) + "', " + Joiner.on(", ").join(names)
                    + " FROM agg_cte");
        }
        return "WITH agg_cte AS (SELECT " + (keys == null ? "" : keys + ", ") + Joiner.on(", ").join(aggregates)
                + " FROM " + from + (keys == null ? "" : " GROUP BY " + keys) + ") "
                + Joiner.on(" UNION ALL ").join(unionSelects);
    }

    // Column names of the rows carrying a column's file-unit distinct counts (see buildFileUnitAggregateSQL);
    // they feed the estimate and are never written as statistics.
    static final String FILE_UNIT_ROW_PREFIX = "__sr_file_units__";

    // An unpartitioned Iceberg table read under the scan budget may be truncated, and then its distinct counts
    // are estimated over file units (see estimateSampleNdv). The collection query itself yields what that needs.
    private boolean collectsFileUnits() {
        return table.isIcebergTable() && table.isUnPartitioned() && resolvedScanRowsCap > 0;
    }

    // buildAggregateThenUnpivotSQL for an unpartitioned table whose sample may be truncated: the aggregate is
    // per file bucket (SAMPLE_NDV_UNITS of them), the usual rows merge the buckets, and a FILE_UNIT_ROW_PREFIX
    // row per column carries the per-bucket distinct-count sum (row count), the distinct counts over the
    // hash-picked third and two thirds of the buckets (data size, null count), the bucket counts "n,third,two"
    // (max) and the merged distinct count (min). One scan serves both the statistics and the estimate.
    private String buildFileUnitAggregateSQL(Table table, String partitionName, List<String> columns,
                                             List<Type> types) {
        String source = "`" + catalogName + "`.`" + db.getOriginName() + "`.`" + table.getName() + "`";
        List<String> projection = new ArrayList<>();
        projection.add("abs(murmur_hash3_32(`_file`)) % " + SAMPLE_NDV_UNITS + " AS g");
        List<String> aggregates = new ArrayList<>();
        List<String> unionSelects = new ArrayList<>();
        String head = "SELECT cast(" + StatsConstants.STATISTIC_EXTERNAL_VERSION + " as INT), '"
                + StringEscapeUtils.escapeSql(partitionName) + "', ";
        // Marker rows are named so no analyzed column can carry the name, and only the query that made them
        // looks them up (see collectStatisticSync).
        String prefix = FILE_UNIT_ROW_PREFIX;
        while (true) {
            String candidate = prefix;
            if (columns.stream().noneMatch(c -> c.startsWith(candidate))) {
                break;
            }
            prefix += "_";
        }
        Map<String, String> markers = new HashMap<>();
        for (int i = 0; i < columns.size(); i++) {
            Type type = types.get(i);
            String col = "v" + i;
            String name = StringEscapeUtils.escapeSql(columns.get(i));
            boolean statable = type.canStatistic() && !type.isCollectionType();
            if (statable) {
                projection.add(StatisticUtils.quoting(table, columns.get(i)) + " AS " + col);
            }
            String p = "c" + i + "_";
            aggregates.add("COUNT(1) AS " + p + "n");
            aggregates.add(fullAnalyzeGetDataSize(statable ? col : "1", type) + " AS " + p + "d");
            if (statable) {
                String value = type.getPrimitiveType().isCharFamily() ? "LEFT(" + col + ", 200)" : col;
                aggregates.add("IFNULL(hll_raw(" + col + "), hll_empty()) AS " + p + "h");
                aggregates.add("COUNT(1) - COUNT(" + col + ") AS " + p + "z");
                aggregates.add("MAX(" + value + ") AS " + p + "x");
                aggregates.add("MIN(" + value + ") AS " + p + "m");
                // Every aggregate is zeroed for an empty scan (no unit rows): the marker is parsed as numbers.
                String hll = "IFNULL(hll_raw_agg(" + p + "h), hll_empty())";
                unionSelects.add(head + "'" + name + "', cast(IFNULL(SUM(" + p + "n), 0) as BIGINT), "
                        + "cast(IFNULL(SUM(" + p + "d), 0) as BIGINT), hex(hll_serialize(" + hll + ")), "
                        + "cast(IFNULL(SUM(" + p + "z), 0) as BIGINT), "
                        + "IFNULL(MAX(" + p + "x), ''), IFNULL(MIN(" + p + "m), '') FROM agg_cte");
                markers.put(prefix + i, columns.get(i));
                unionSelects.add(head + "'" + prefix + i + "', "
                        + "cast(IFNULL(SUM(hll_cardinality(" + p + "h)), 0) as BIGINT), "
                        + "cast(IFNULL(hll_cardinality(hll_raw_agg(if(g % 3 < 1, " + p + "h, NULL))), 0) as BIGINT), "
                        + "hex(hll_serialize(hll_empty())), "
                        + "cast(IFNULL(hll_cardinality(hll_raw_agg(if(g % 3 < 2, " + p + "h, NULL))), 0) as BIGINT), "
                        + "concat(count(*), ',', IFNULL(sum(if(g % 3 < 1, 1, 0)), 0), ',', "
                        + "IFNULL(sum(if(g % 3 < 2, 1, 0)), 0)), "
                        + "cast(IFNULL(hll_cardinality(" + hll + "), 0) as VARCHAR) FROM agg_cte");
            } else {
                unionSelects.add(head + "'" + name + "', cast(IFNULL(SUM(" + p + "n), 0) as BIGINT), "
                        + "cast(IFNULL(SUM(" + p + "d), 0) as BIGINT), "
                        + "hex(hll_serialize(hll_empty())), cast(0 as BIGINT), '', '' FROM agg_cte");
            }
        }
        String sql = "WITH agg_cte AS (SELECT g, " + Joiner.on(", ").join(aggregates) + " FROM (SELECT "
                + Joiner.on(", ").join(projection) + " FROM " + source + ") t GROUP BY g) "
                + Joiner.on(" UNION ALL ").join(unionSelects);
        fileUnitMarkers.put(sql, markers);
        return sql;
    }

    // Per column {units, thirdUnits, twoThirdsUnits, merged, third, twoThirds, perUnitSum} from the file-unit
    // rows of the collection query; filled while collecting, read by estimateSampleNdv.
    private final Map<String, double[]> fileUnitStats = new ConcurrentHashMap<>();
    // Marker row name -> column, per file-unit collection query.
    private final Map<String, Map<String, String>> fileUnitMarkers = new ConcurrentHashMap<>();

    static boolean useAggregateShape() {
        return "agg".equalsIgnoreCase(Config.connector_table_analyze_collect_sql_shape);
    }

>>>>>>> e8c5909 ([BugFix] Split external ANALYZE columns into parallel scan branches (#87300))
    private String buildColumnSelectFromCTE(Table table, String partitionName, String columnName, Type columnType) {
        VelocityContext context = new VelocityContext();

        String columnNameStr = StringEscapeUtils.escapeSql(columnName);
        String quoteColumnName = StatisticUtils.quoting(table, columnName);
        Collection<String> nullValues = resolveNullValues(table);

        context.put("version", StatsConstants.STATISTIC_EXTERNAL_VERSION);
        context.put("partitionNameStr", table.isIcebergTable() ? partitionName :
                PartitionUtil.normalizePartitionName(partitionName, table.getPartitionColumnNames(), nullValues));
        context.put("columnNameStr", columnNameStr);
        context.put("dataSize", fullAnalyzeGetDataSize(quoteColumnName, columnType));

        if (!columnType.canStatistic() || columnType.isCollectionType()) {
            context.put("hllFunction", "hex(hll_serialize(hll_empty()))");
            context.put("countNullFunction", "0");
            context.put("maxFunction", "''");
            context.put("minFunction", "''");
        } else {
            context.put("hllFunction", "hex(hll_serialize(IFNULL(hll_raw(" + quoteColumnName + "), hll_empty())))");
            context.put("countNullFunction", "COUNT(1) - COUNT(" + quoteColumnName + ")");
            context.put("maxFunction", getMinMaxFunction(columnType, quoteColumnName, true));
            context.put("minFunction", getMinMaxFunction(columnType, quoteColumnName, false));
        }

        return build(context, BATCH_FULL_STATISTIC_SELECT_TEMPLATE);
    }

    private Collection<String> resolveNullValues(Table table) {
        if (table.isIcebergTable()) {
            return Collections.singleton(IcebergApiConverter.PARTITION_NULL_VALUE);
        } else if (table.isPaimonTable()) {
            return PaimonMetadata.PARTITION_NULL_VALUES;
        } else {
            return Collections.singleton(HiveMetaClient.PARTITION_NULL_VALUE);
        }
    }

    private List<String> generatePartitionPredicates(Table table, String partitionName, Collection<String> nullValues) {
        if (table.isIcebergTable()) {
            return generatePartitionPredicatesForIcebergTable((IcebergTable) table, partitionName);
        }
        List<String> partitionColumnNames = table.getPartitionColumnNames();
        List<String> partitionValues = PartitionUtil.toPartitionValues(partitionName);
        List<String> partitionPredicate = Lists.newArrayList();
        for (int i = 0; i < partitionColumnNames.size(); i++) {
            String partitionColumnName = partitionColumnNames.get(i);
            String partitionValue = partitionValues.get(i);
            if (nullValues.contains(partitionValue)) {
                partitionPredicate.add(StatisticUtils.quoting(partitionColumnName) + " IS NULL");
            } else {
                partitionPredicate.add(StatisticUtils.quoting(partitionColumnName) + " = '" + partitionValue + "'");
            }
        }
        return partitionPredicate;
    }

    private List<String> generatePartitionPredicatesForIcebergTable(IcebergTable table, String partitionName) {
        List<PartitionInfo> partitionInfos = IcebergPartitionTraits.build(table).
                getPartitions(Lists.newArrayList(partitionName));
        Preconditions.checkArgument(partitionInfos.size() == 1,
                "Partition %s not found in table %s", partitionName, table.getName());
        Partition partition = (Partition) partitionInfos.get(0);
        PartitionSpec spec = table.getNativeTable().specs().get(partition.getSpecId());
        if (spec == null) {
            // Fallback to current spec when the provided specId is not found
            spec = table.getNativeTable().spec();
        }

        Schema schema = spec.schema();
        List<PartitionField> partitionFields = spec.fields();
        List<String> partitionValues = PartitionUtil.toPartitionValues(partitionName);
        if (partitionValues.size() != partitionFields.size()) {
            throw new StarRocksConnectorException("Partition values size %s not match spec fields size %s in %s",
                    partitionValues.size(), partitionFields.size(), partitionName);
        }

        List<String> partitionPredicate = Lists.newArrayList();
        for (int i = 0; i < partitionFields.size(); i++) {
            PartitionField field = partitionFields.get(i);
            String partitionColumnName = schema.findColumnName(field.sourceId());
            String partitionValue = partitionValues.get(i);
            if (partitionValue.equals(IcebergApiConverter.PARTITION_NULL_VALUE)) {
                partitionPredicate.add(StatisticUtils.quoting(partitionColumnName) + " IS NULL");
            } else if (isSupportedPartitionTransform(field)) {
                partitionPredicate.add(IcebergPartitionUtils.convertPartitionTransformToPredicate(table, field,
                        partitionColumnName, partitionValue));
            } else {
                partitionPredicate.add(StatisticUtils.quoting(partitionColumnName) + " = '" + partitionValue + "'");
            }
        }
        return partitionPredicate;
    }

    // only iceberg table support partition transform
    // now only support identity/year/month/day/hour transform
    boolean isSupportedPartitionTransform(PartitionField partitionField) {
        // only iceberg table support partition transform
        if (!table.isIcebergTable()) {
            return false;
        }

        IcebergPartitionTransform transform = IcebergPartitionTransform.fromString(partitionField.transform().toString());
        if (!IcebergPartitionUtils.isSupportedConvertPartitionTransform(transform)) {
            LOG.warn("Partition transform {} not supported to analyze, table: {}", transform, table.getName());
            throw new StarRocksConnectorException("Partition transform " + transform + " not supported to analyze, " +
                    "table: " + table.getName());
        }

        return true;
    }

    @Override
    public void collectStatisticSync(String sql, ConnectContext context, AnalyzeStatus analyzeStatus) throws Exception {
        // Calculate and set remaining timeout for this SQL task
        int remainingTimeoutS = calculateAndSetRemainingTimeout(context, analyzeStatus);
        // ...but do not let one query have the job's whole remaining budget. A collection query reads a single
        // partition under a hard scan cap (Config.connector_table_analyze_scan_bytes_cap) into constant-size
        // sketches, and in practice returns in well under a second. One that runs for minutes is stuck behind
        // something, not working; letting it hold the entire budget means the partitions after it are never
        // attempted, and it is worse now that a query can be retried. Giving up on that partition and moving
        // on costs at most one partition's worth of coverage, which the failure tolerance already absorbs.
        long queryTimeoutCap = Config.connector_table_analyze_query_timeout;
        if (queryTimeoutCap > 0) {
            context.getSessionVariable().setQueryTimeoutS((int) Math.min(remainingTimeoutS, queryTimeoutCap));
        }

        LOG.debug("statistics collect sql : " + sql);
        StatisticExecutor executor = new StatisticExecutor();

        // set default session variables for stats context
        setDefaultSessionVariable(context);

        List<TStatisticData> dataList = executor.executeStatisticDQL(context, sql);

        String hashedTableUuid = StatisticUtils.hashTableUuidForPkStorage(table.getUUID());
        for (TStatisticData data : dataList) {
            // Extrapolate a bounded-cost truncated sample back to the full partition. No-op (scale=1) when the
            // partition was not truncated or its total is unknown.
            ScaledStats scaled = scaleStatisticData(data);

            List<String> params = Lists.newArrayList();
            List<Expr> row = Lists.newArrayList();

            params.add("'" + hashedTableUuid + "'");
            params.add("'" + StringEscapeUtils.escapeSql(data.getPartitionName()) + "'");
            params.add("'" + StringEscapeUtils.escapeSql(data.getColumnName()) + "'");
            params.add("'" + catalogName + "'");
            params.add("'" + db.getOriginName() + "'");
            params.add("'" + table.getName() + "'");
            params.add(String.valueOf(scaled.rowCount));
            params.add(String.valueOf(scaled.dataSize));
            params.add("hll_deserialize(unhex('mockData'))");
            params.add(String.valueOf(scaled.nullCount));
            params.add("'" + data.getMax() + "'");
            params.add("'" + data.getMin() + "'");
            params.add("now()");
            // int
            row.add(new StringLiteral(hashedTableUuid)); // table id, wait to byte
            row.add(new StringLiteral(data.getPartitionName()));
            row.add(new StringLiteral(data.getColumnName())); // column name, 20 byte
            row.add(new StringLiteral(catalogName));
            row.add(new StringLiteral(db.getOriginName()));
            row.add(new StringLiteral(table.getName()));
            row.add(new IntLiteral(scaled.rowCount, IntegerType.BIGINT)); // row count, 8 byte
            row.add(new IntLiteral(scaled.dataSize, IntegerType.BIGINT)); // data size, 8 byte
            row.add(hllDeserialize(data.getHll())); // hll, 32 kB
            row.add(new IntLiteral(scaled.nullCount, IntegerType.BIGINT)); // null count, 8 byte
            row.add(new StringLiteral(data.getMax())); // max, 200 byte
            row.add(new StringLiteral(data.getMin())); // min, 200 byte
            row.add(nowFn()); // update time, 8 byte

            rowsBuffer.add(row);
            sqlBuffer.add("(" + String.join(", ", params) + ")");
        }
        // Deliberately does not flush. Writing the buffer is a job-level step, not part of collecting this
        // partition: the buffer holds rows from many partitions, and the caller has already decided this
        // query succeeded. Flushing here would attribute a write failure to whichever partition happened to
        // fill the buffer, dropping it from the recorded coverage while its rows stay buffered and land on
        // the next successful write - leaving the read path dividing those rows by a denominator that does
        // not count them. The caller flushes instead (see executeCollectSQLList).
    }

    protected void flushInsertStatisticsData(ConnectContext context, boolean force) throws Exception {
        // hll serialize to hex, about 32kb
        long bufferSize = 33L * 1024 * rowsBuffer.size();
        if (bufferSize < Config.statistic_full_collect_buffer && !force) {
            return;
        }
        if (rowsBuffer.isEmpty()) {
            return;
        }

        int count = 0;
        int maxRetryTimes = 5;
        StatementBase insertStmt = createInsertStmt();
        do {
            LOG.debug("statistics insert sql size:" + rowsBuffer.size());
            StmtExecutor executor = StmtExecutor.newInternalExecutor(context, insertStmt);
            context.setExecutor(executor);
            context.setQueryId(UUIDUtil.genUUID());
            context.setStartTime();
            executor.execute();

            if (context.getState().getStateType() == QueryState.MysqlStateType.ERR) {
                LOG.warn("Statistics collect fail | {} | Error Message [{}]", DebugUtil.printId(context.getQueryId()),
                        context.getState().getErrorMessage());
                String errorMessage = context.getState().getErrorMessage();
                if (StringUtils.contains(errorMessage, TOO_MANY_VERSIONS_MARKER)) {
                    Thread.sleep(Config.statistic_collect_too_many_version_sleep);
                    count++;
                } else if (StringUtils.contains(errorMessage, PROCESS_MEMORY_EXHAUSTED_MARKER)) {
                    // Same transient condition the collection queries wait out, hitting the write instead of
                    // the read: the backend is out of memory because of something else, and this insert is a
                    // few hundred small rows. Failing here is the worst moment to fail - every partition has
                    // already been collected and is sitting in this buffer, so giving up throws away the whole
                    // job's work. The buffer is only cleared on success, so retrying resends exactly the same
                    // rows.
                    LOG.warn("[ExternalStats] backend out of memory on statistics insert, retrying | rows={} " +
                            "attempt={} backoffMs={}", rowsBuffer.size(), count + 1, retryBackoffMillis(0));
                    Thread.sleep(retryBackoffMillis(0));
                    count++;
                } else {
                    throw new DdlException(errorMessage);
                }
            } else {
                sqlBuffer.clear();
                rowsBuffer.clear();
                return;
            }
        } while (count < maxRetryTimes);

        throw new DdlException(context.getState().getErrorMessage());
    }

    private StatementBase createInsertStmt() {
        List<String> targetColumnNames = StatisticUtils.buildStatsColumnDef(EXTERNAL_FULL_STATISTICS_TABLE_NAME).stream()
                .map(ColumnDef::getName)
                .collect(Collectors.toList());

        String sql = "INSERT INTO external_column_statistics(" + String.join(", ", targetColumnNames) +
                ") values " + String.join(", ", sqlBuffer) + ";";
        QueryStatement qs = new QueryStatement(new ValuesRelation(rowsBuffer, targetColumnNames));
        TableRef tableRef = new TableRef(QualifiedName.of(Lists.newArrayList("_statistics_", "external_column_statistics")),
                null, NodePosition.ZERO);
        InsertStmt insert = new InsertStmt(tableRef, qs);
        insert.setTargetColumnNames(targetColumnNames);
        insert.setOrigStmt(new OriginStatement(sql, 0));
        return insert;
    }
}
