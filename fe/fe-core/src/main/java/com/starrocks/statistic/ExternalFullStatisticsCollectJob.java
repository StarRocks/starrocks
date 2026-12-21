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
import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.common.hash.HashFunction;
import com.google.common.hash.Hashing;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonParser;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.DeltaLakeTable;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.common.util.SqlUtils;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.ConnectorPartitionTraits;
import com.starrocks.connector.PartitionInfo;
import com.starrocks.connector.PartitionUtil;
import com.starrocks.connector.ScanBudgetSampler;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.hive.HiveMetaClient;
import com.starrocks.connector.iceberg.IcebergApiConverter;
import com.starrocks.connector.iceberg.IcebergPartitionTransform;
import com.starrocks.connector.iceberg.IcebergPartitionUtils;
import com.starrocks.connector.iceberg.Partition;
import com.starrocks.connector.paimon.PaimonMetadata;
import com.starrocks.connector.partitiontraits.IcebergPartitionTraits;
import com.starrocks.connector.statistics.StatisticsUtils;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.QueryState;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.SimpleExecutor;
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
import com.starrocks.thrift.TResultBatch;
import com.starrocks.thrift.TStatisticData;
import com.starrocks.type.IntegerType;
import com.starrocks.type.Type;
import io.netty.buffer.Unpooled;
import org.apache.commons.collections4.ListUtils;
import org.apache.commons.lang.StringEscapeUtils;
import org.apache.commons.lang.StringUtils;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.velocity.VelocityContext;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;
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
            ", $partitionNameExpr" + // VARCHAR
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
    // Full partition list for the table, independent of which partitions this job actually scans data
    // for (`partitionNames`, which for a SAMPLE job is only the sampled subset). Defaults to
    // `partitionNames`: a FULL job's `partitionNames` already covers every partition (or the caller's
    // explicit scope, which this job's own scan already matches). ExternalSampleStatisticsCollectJob
    // overrides this to the table's true full partition list, so it can scan direct-value partition
    // columns (see StatisticUtils#isDirectValuePartitionColumn) across every partition while other
    // columns stay within the sampled subset - see its buildCollectSQLList override.
    protected List<String> allPartitionNames;
    // Whether this job scans every partition the table has, and how many partitions the table has, as known to
    // the caller that built it (see StatisticsCollectJobFactory#buildExternalStatisticsCollectJob). A FULL job
    // that refreshes only some partitions leaves rows of earlier runs for the rest, which may or may not cover
    // the table, so its result is committed as SAMPLE over the table's partition count and read through the
    // SAMPLE extrapolation rather than trusted as whole-table values. Defaults describe an unknown table
    // partition list, which keeps the FULL commit this job always made.
    private boolean scansWholeTable = true;
    private int tablePartitionCount = -1;
    private final List<String> sqlBuffer = Lists.newArrayList();
    private final List<List<Expr>> rowsBuffer = Lists.newArrayList();
    // Per-partition total row count from connector metadata (Iceberg PARTITIONS table), used to extrapolate a
    // bounded-cost truncated sample back to the full partition. Empty when no scan budget is active or the
    // connector cannot supply per-partition row counts - then statistics are stored as raw sample values.
    private Map<String, Long> partitionTotalRowCounts = Collections.emptyMap();
    private long resolvedScanRowsCap = 0;
    private long resolvedScanFilesCap = 0;
    private long resolvedScanBytesCap = 0;
    private Map<String, long[]> partitionScanSizes = Collections.emptyMap();
    // Rows actually scanned per partition whose sample the scan budget truncated (scanned < metadata total), for
    // reporting how much of the table the stored statistics are extrapolated from. Written by the collection
    // queries, which may run in parallel.
    private final Map<String, Long> truncatedPartitionScannedRows = new ConcurrentHashMap<>();
    // Whole-table distinct count per column, estimated from a truncated sample of an unpartitioned table (see
    // estimateSampleNdv). Empty unless such a sample was taken; committed into ColumnStatsMeta.
    protected Map<String, Double> sampleNdvEstimates = Collections.emptyMap();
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

    // Tolerating a failed query means the rows this job writes cover fewer partitions than it set out to
    // scan, so what actually landed has to be recorded per column rather than assumed to be `partitionNames`
    // (see ColumnStatsMeta#sampledPartitionsHashValue, which is the denominator every SAMPLE row count is
    // extrapolated by). Tracked per column, not per partition, because one partition is scanned by several
    // column-group queries (see buildCollectSQLListForColumns) that can fail independently: a partition whose
    // second group failed still has durable, correct rows for the first group's columns and must stay in
    // those columns' denominator.
    protected final Map<String, Set<String>> collectedPartitionsByColumn = Maps.newHashMap();
    // Partitions an earlier, unfinished collection already covered, per column - only for columns whose
    // recorded coverage is short. A query whose every column is in here for a given partition is skipped,
    // so a resumed run spends its budget on what is actually missing instead of redoing the table from
    // the start. Empty on an ordinary run, where nothing may be skipped. Built from committed metadata
    // held in memory (see resolveResumableCollectedPartitions); no connector metadata is fetched for it.
    private Map<String, Set<Long>> resumeAlreadyCollectedByColumn = Collections.emptyMap();
    private int skippedResumedTasks = 0;
    private long failedSQLNum = 0;
    private long totalSQLNum = 0;
    private Exception lastFailure = null;

    // When this job was built, which is right after its partition list was read (see
    // StatisticsCollectJobFactory#createExternalFullStatsJob). The statistics it commits are stamped with this
    // time, not with when the job ended: the next incremental run only collects partitions modified after the
    // stamp, so a partition committed while this job was queued or running - and therefore missing from its
    // list - would otherwise be skipped until it changed again.
    private final LocalDateTime createTime = LocalDateTime.now();

    // One CTE query plus the (partition, columns) it collects, so a failed query can be attributed to exactly
    // the statistics it failed to produce. Carrying the SQL alone loses that - the partition and columns are
    // only recoverable by parsing the text back out.
    protected static final class CollectTask {
        private final List<String> partitionNames;
        private final List<String> columnNames;
        private final String sql;
        private final int scanBranchCount;

        CollectTask(String partitionName, List<String> columnNames, String sql) {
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
            this.columnNames = columnNames;
            this.sql = sql;
            this.scanBranchCount = scanBranchCount;
        }

        public String getPartitionName() {
            return partitionNames.size() == 1 ? partitionNames.get(0) : partitionNames.toString();
        }

        public List<String> getPartitionNames() {
            return partitionNames;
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
        this.allPartitionNames = partitionNames;
    }

    public void setTablePartitions(boolean scansWholeTable, int tablePartitionCount) {
        this.scansWholeTable = scansWholeTable;
        this.tablePartitionCount = tablePartitionCount;
    }

    public boolean scansWholeTable() {
        return scansWholeTable;
    }

    // -1 when the caller did not know the table's partition list.
    public int getTablePartitionCount() {
        return tablePartitionCount;
    }

    @Override
    public String getCatalogName() {
        return catalogName;
    }

    public List<String> getPartitionNames() {
        return partitionNames;
    }

    public LocalDateTime getCreateTime() {
        return createTime;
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
        // normal query path (read back in the scan nodes, see StatisticsScanCaps). Restored in the finally block. All three <= 0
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
        long deadlineMillis = Config.statistic_collect_query_timeout > 0
                ? startMs + Config.statistic_collect_query_timeout * 1000L : 0;
        prepareScanBudget(scanBytesCap, scanFilesCap, scanRowsCap, jobId, deadlineMillis,
                () -> Thread.currentThread().isInterrupted()
                        || GlobalStateMgr.getCurrentState().getAnalyzeMgr().isAnalyzeCancelled(jobId));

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
            // Still under the scan budget, so the estimate reads the same hash-picked files the rows came from.
            estimateSampleNdv(context, analyzeStatus, jobId);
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
            sessionVariable.setCboCTEMaxLimit(savedCboCteMaxLimit);
            reportScanCoverage(analyzeStatus, jobId);
            LOG.info("[ExternalStats] collect end | jobId={} catalog={} db={} table={} status={} " +
                            "durationMs={} partitions={} columns={} reason={}",
                    jobId, catalogName, db.getOriginName(), table.getName(),
                    status, System.currentTimeMillis() - startMs,
                    partitionNames.size(), columnNames.size(), failureReason);
        }
    }

    // Runs the job's collection SQL to completion, force-flushing and cleaning up stale raw-keyed rows
    // once every query succeeds. Extracted out of collect() so ExternalSampleStatisticsCollectJob can
    // override it to run direct-value and sampled-partition columns as two independent phases (see its
    // override) instead of one flat query list - each phase gets its own force-flush and, for the
    // direct-value phase, an immediate ColumnStatsMeta commit, so a later phase's failure can't
    // retroactively erase an earlier phase's already-successful results (see PR #60703 review
    // discussion).
    protected void runCollectPhases(ConnectContext context, AnalyzeStatus analyzeStatus, long jobId) throws Exception {
        int parallelism = Math.max(1, context.getSessionVariable().getStatisticCollectParallelism());
        resolveResumableCollectedPartitions();
        List<CollectTask> collectTasks = buildCollectSQLList(parallelism);
        totalSQLNum = collectTasks.size();
        executeCollectPhase(collectTasks, context, analyzeStatus, 0, collectTasks.size(), parallelism);
        flushInsertStatisticsData(context, true);
        cleanupStaleRawKeyedRows(context, jobId);
        cleanupDroppedPartitionStats(context, jobId);
        reportToleratedFailures(analyzeStatus, jobId);
    }

    // Runs one phase's queries and, however the phase ends, leaves what it managed to collect on disk.
    //
    // The buffered rows are the job's entire output so far, and when the job is about to fail they are all
    // there is. Dropping them means the next attempt starts from nothing - and on a table where collection
    // keeps being cut short, always starting from nothing is how it never finishes at all. Keeping them is
    // only safe because the metadata committed alongside records the coverage they actually have (see
    // StatisticExecutor#commitExternalColumnStatsMeta), so a partial result is used as a partial result
    // instead of being mistaken for the whole table.
    protected long executeCollectPhase(List<CollectTask> collectTasks, ConnectContext context,
                                       AnalyzeStatus analyzeStatus, long finishedSQLNum, long totalCollectSQL,
                                       int parallelism) throws Exception {
        try {
            return executeCollectSQLList(collectTasks, context, analyzeStatus, finishedSQLNum, totalCollectSQL,
                    parallelism);
        } catch (Exception e) {
            try {
                flushInsertStatisticsData(context, true);
            } catch (Exception flushFailure) {
                // Nothing reached storage, so there is nothing to commit metadata for either. The
                // collection failure is what the job reports.
                if (flushFailure != e) {
                    e.addSuppressed(flushFailure);
                }
                LOG.warn("[ExternalStats] failed to persist partial results of a failed collection | jobId={} " +
                        "catalog={} db={} table={}", analyzeStatus.getId(), catalogName, db.getOriginName(),
                        table.getName(), flushFailure);
            }
            throw e;
        }
    }

    // Runs every CTE query in `collectTasks` (in order). `finishedSQLNum`/`totalCollectSQL` let a
    // caller running multiple phases report smooth overall progress instead of resetting to 0% at the
    // start of each phase. Returns the updated finishedSQLNum so the caller can chain further phases.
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
    // out rather than counted (see collectWithRetryOnSharedMemoryPressure); the budget is left for failures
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

            Exception failure = collectWithRetryOnSharedMemoryPressure(task, context, analyzeStatus);
            if (failure != null) {
                failedSQLNum++;
                lastFailure = failure;
                LOG.warn("[ExternalStats] collect sql failed | jobId={} catalog={} db={} table={} partition={} " +
                                "columns={} failed={}/{}",
                        analyzeStatus.getId(), catalogName, db.getOriginName(), table.getName(),
                        StatisticUtils.summarizeNamesForLog(task.getPartitionNames()), task.getColumnNames(),
                        failedSQLNum, totalCollectSQL, failure);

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
            // that were never queried at all (see DO_NOT_COLLECT_PARTITIONS in buildCollectSQLListForColumns)
            // must not count either, which is why this is built up from executed tasks instead of subtracting
            // failures from the requested partition list.
            for (String columnName : task.getColumnNames()) {
                collectedPartitionsByColumn.computeIfAbsent(columnName, k -> Sets.newLinkedHashSet())
                        .addAll(task.getPartitionNames());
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
    // Only a shared budget running out is retried - the backend process, the query pool, a resource group
    // or its shared memory pool, any of which a neighbour can fill. A limit that belongs to this query alone
    // (the single-query limit, a resource group's big-query limit) means it is too big for its own budget,
    // which a retry would reproduce exactly; the distinction comes from the backend's own wording (see
    // StatisticsCollectJob#isSharedMemoryExhausted).
    private Exception collectWithRetryOnSharedMemoryPressure(CollectTask task, ConnectContext context,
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

                if (attempt >= maxSharedMemoryRetries() || !isSharedMemoryExhausted(e)) {
                    return e;
                }
                long backoffMs = retryBackoffMillis(attempt);
                LOG.info("[ExternalStats] backend out of memory, retrying | jobId={} catalog={} db={} table={} " +
                                "partition={} attempt={} backoffMs={}",
                        analyzeStatus.getId(), catalogName, db.getOriginName(), table.getName(),
                        StatisticUtils.summarizeNamesForLog(task.getPartitionNames()), attempt + 1, backoffMs);
                // The job's waiting budget is shared by every query it runs: a shortage that outlasts the
                // budget is not a spike, and continuing to wait it out would cost the whole job's deadline
                // for nothing (see awaitBackendMemory).
                if (!awaitBackendMemory(backoffMs)) {
                    return e;
                }
            }
        }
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

    // Set by a multi-phase runCollectPhases override, which knows the job's total query count before the
    // first phase starts: the failure-tolerance ratio and the reported counts must be measured against the
    // whole job, not against one phase.
    protected void setTotalSQLNum(long totalSQLNum) {
        this.totalSQLNum = totalSQLNum;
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

    // How many partitions this job set out to collect for each of its columns - the denominator a
    // column's coverage is measured against, both when deciding whether what was collected is worth
    // recording and when a later run asks whether the column is still short (see
    // ColumnStatsMeta#isCoverageIncomplete). Every column of a full job asks for the same partitions,
    // which is not true of the sample job (see its override). Derived from the partition list the job
    // already holds: nothing here goes back to the connector for metadata.
    public Map<String, Integer> getRequestedPartitionCountByColumn() {
        int requested = getRequestedPartitionCount();
        Map<String, Integer> result = Maps.newHashMap();
        columnNames.forEach(column -> result.put(column, requested));
        return result;
    }

    protected static Set<Long> hashPartitionNames(Collection<String> partitions) {
        HashFunction hashFunction = Hashing.murmur3_128();
        Set<Long> hashes = new LinkedHashSet<>();
        for (String partition : partitions) {
            hashes.add(hashFunction.hashUnencodedChars(partition).asLong());
        }
        return hashes;
    }

    // Whether a read of the partition may be cut by the scan caps without its statistics being scaled back to
    // the whole partition (its total row count is unknown, see scaleStatisticData).
    protected boolean mayTruncateUnscaled(String partitionName) {
        boolean capped = resolvedScanRowsCap > 0 || resolvedScanFilesCap > 0 || resolvedScanBytesCap > 0;
        return capped && !partitionTotalRowCounts.containsKey(partitionName);
    }

    // Fetch per-partition totals up front so a budget-truncated sample can be extrapolated back to the full
    // partition (see scaleStatisticData), and their files and bytes for batching. Cheap: one PARTITIONS metadata
    // scan, and only when a budget is actually active.
    @VisibleForTesting
    void prepareScanBudget(long scanBytesCap, long scanFilesCap, long scanRowsCap, long jobId) {
        prepareScanBudget(scanBytesCap, scanFilesCap, scanRowsCap, jobId, 0, null);
    }

    @VisibleForTesting
    void prepareScanBudget(long scanBytesCap, long scanFilesCap, long scanRowsCap, long jobId,
                           long deadlineMillis, BooleanSupplier cancelled) {
        partitionTotalRowCounts = buildPartitionTotalRowCounts(scanBytesCap, scanFilesCap, scanRowsCap, jobId,
                deadlineMillis, cancelled);
        resolvedScanRowsCap = scanRowsCap;
        resolvedScanFilesCap = scanFilesCap;
        resolvedScanBytesCap = scanBytesCap;
        partitionScanSizes = buildPartitionScanSizes(jobId);
    }

    // Resolves a scan cap: an explicit ANALYZE ... PROPERTIES value wins over the global Config default;
    // an absent or unparseable property falls back to the Config value. <= 0 means the dimension is unlimited.
    private long resolveScanCap(String propertyKey, long configDefault, long jobId) {
        return resolveScanCap(properties, propertyKey, configDefault, jobId);
    }

    public static long resolveScanCap(Map<String, String> properties, String propertyKey, long configDefault, long jobId) {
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
    //
    // Uses allPartitionNames, not partitionNames: for a SAMPLE job, direct-value partition columns (see
    // StatisticUtils#isDirectValuePartitionColumn) are scanned across every partition in allPartitionNames,
    // not just the sampled partitionNames subset - looking up only partitionNames here would leave every
    // "extra" partition's total unknown, silently skipping extrapolation (and under-reporting row_count)
    // for any of them that a scan-budget cap truncates. allPartitionNames always covers partitionNames too
    // (it's a superset - see ExternalSampleStatisticsCollectJob's constructor), so this is a strict widening,
    // never a behavior change for a plain FULL job where the two lists are already identical.
    private Map<String, Long> buildPartitionTotalRowCounts(long bytesCap, long filesCap, long rowsCap, long jobId,
                                                           long deadlineMillis, BooleanSupplier cancelled) {
        boolean budgetActive = bytesCap > 0 || filesCap > 0 || rowsCap > 0;
        if (!budgetActive) {
            return Collections.emptyMap();
        }
        try {
            // Connector-agnostic: each PartitionTraits decides whether it can supply per-partition totals
            // (Iceberg via the PARTITIONS metadata table, Delta Lake from its add-files; others return empty ->
            // no extrapolation). A connector that scans metadata bounds that scan by the same enumeration budget
            // (plus the job deadline / cancellation) and returns no totals if it cannot finish.
            Map<String, Long> rowCounts = ConnectorPartitionTraits.build(table).getPartitionRowCounts(
                    allPartitionNames, ScanBudgetSampler.maxEnumeratedFiles(filesCap,
                            Config.connector_table_analyze_sample_enumeration_ratio), deadlineMillis, cancelled);
            return withStoredPartitionNames(rowCounts);
        } catch (Exception e) {
            // Never fail collection over missing extrapolation input: fall back to raw sample values.
            LOG.warn("[ExternalStats] failed to fetch partition row counts for extrapolation | jobId={} " +
                    "catalog={} db={} table={}", jobId, catalogName, db.getOriginName(), table.getName(), e);
            return Collections.emptyMap();
        }
    }

    // A non-Iceberg connector stores its rows under the normalized partition name (see storedPartitionName), while
    // the job addresses its partitions by the connector's raw name: keep both spellings of each total so the
    // extrapolation and per-partition report find a partition under either one. Iceberg stores names as listed.
    private Map<String, Long> withStoredPartitionNames(Map<String, Long> rowCounts) {
        if (rowCounts.isEmpty() || table.isIcebergTable()) {
            return rowCounts;
        }
        Collection<String> nullValues = resolveNullValues(table);
        Map<String, Long> result = new LinkedHashMap<>(rowCounts);
        for (Map.Entry<String, Long> entry : rowCounts.entrySet()) {
            result.putIfAbsent(storedPartitionName(table, entry.getKey(), nullValues), entry.getValue());
        }
        return result;
    }

    // Files and bytes per partition, so a query covering several partitions can be kept within the files and
    // bytes caps too (see batchSmallPartitions). Only fetched when batching could happen; empty on failure,
    // which leaves every partition collected on its own.
    private Map<String, long[]> buildPartitionScanSizes(long jobId) {
        if (Config.connector_table_analyze_partitions_per_query <= 1 || resolvedScanRowsCap <= 0
                || partitionTotalRowCounts.isEmpty()) {
            return Collections.emptyMap();
        }
        try {
            return ConnectorPartitionTraits.build(table).getPartitionScanSizes(allPartitionNames);
        } catch (Exception e) {
            LOG.warn("[ExternalStats] failed to fetch partition file sizes | jobId={} catalog={} db={} table={}",
                    jobId, catalogName, db.getOriginName(), table.getName(), e);
            return Collections.emptyMap();
        }
    }

    // Extrapolates one (partition, column) statistics row from the scanned sample to the full partition when
    // the bounded-cost scan truncated it. row_count is set to the exact metadata total; null_count and
    // data_size scale by (total / sample) so the derived null-fraction and average-row-size (consumed as
    // ratios against row_count) stay correct. NDV (the HLL sketch) is NOT scaled - it cannot be cheaply
    // extrapolated, so it remains a sample undercount (documented degradation). No-op when the partition was
    // not truncated (sample >= total) or its total is unknown.
    private ScaledStats scaleStatisticData(TStatisticData data) throws DdlException {
        Long total = partitionTotalRowCounts.get(data.getPartitionName());
        if (total != null && total > 0 && data.getRowCount() <= 0) {
            throw new DdlException(String.format("Statistics sample of partition %s is empty though metadata " +
                    "reports %d rows", data.getPartitionName(), total));
        }
        if (total != null && data.getRowCount() > 0 && total > data.getRowCount()) {
            truncatedPartitionScannedRows.merge(data.getPartitionName(), data.getRowCount(), Math::max);
        }
        return extrapolate(data.getRowCount(), data.getNullCount(), (long) data.getDataSize(), total);
    }

    // The Delta snapshot the job's partition row counts were read from; null for other connectors (or a table
    // without a loaded snapshot, e.g. tests).
    protected Long expectedDeltaSnapshotVersion() {
        if (!(table instanceof DeltaLakeTable deltaTable)) {
            return null;
        }
        try {
            return deltaTable.getDeltaSnapshot() == null ? null : deltaTable.getDeltaSnapshot().getVersion();
        } catch (RuntimeException e) {
            return null;
        }
    }

    // The Delta snapshot the collection SQL would plan against now, read through the catalog-level metadata (no
    // query-level cache) so it matches what a fresh internal query sees. Null when unavailable.
    protected Long currentDeltaSnapshotVersion() {
        if (!(table instanceof DeltaLakeTable)) {
            return null;
        }
        try {
            Optional<ConnectorMetadata> metadata = GlobalStateMgr.getCurrentState().getMetadataMgr()
                    .getOptionalMetadata(Optional.empty(), catalogName);
            if (metadata.isEmpty()) {
                return null;
            }
            Table current = metadata.get().getTable(ConnectContext.get(), table.getCatalogDBName(),
                    table.getCatalogTableName());
            if (current instanceof DeltaLakeTable currentDelta && currentDelta.getDeltaSnapshot() != null) {
                return currentDelta.getDeltaSnapshot().getVersion();
            }
        } catch (Exception e) {
            LOG.warn("[ExternalStats] failed to read current Delta snapshot version | catalog={} db={} table={}",
                    catalogName, db.getOriginName(), table.getName(), e);
        }
        return null;
    }

    private boolean deltaVersionMatches(Long expected) {
        if (expected == null) {
            return true;
        }
        Long current = currentDeltaSnapshotVersion();
        // Fail closed: if the current snapshot cannot be read the scan may be on another version than the totals.
        return current != null && current.equals(expected);
    }

    private void checkDeltaSnapshotUnchanged(Long expected) throws DdlException {
        if (!deltaVersionMatches(expected)) {
            throw new DdlException("Delta table snapshot changed during statistics collection: expected version "
                    + expected + ", found " + currentDeltaSnapshotVersion());
        }
    }

    public Map<String, Double> getSampleNdvEstimates() {
        return sampleNdvEstimates;
    }

    // Estimated whole-table row and null counts per column ({rows, nulls}), filled by subclasses that
    // estimate by strata; empty otherwise.
    protected Map<String, double[]> sampleRowEstimates = Collections.emptyMap();

    public Map<String, ExternalSampleEstimate> getSampleEstimates() {
        Map<String, ExternalSampleEstimate> estimates = new HashMap<>();
        for (Map.Entry<String, Double> e : sampleNdvEstimates.entrySet()) {
            estimates.put(e.getKey(), new ExternalSampleEstimate(e.getValue(), 0, 0));
        }
        for (Map.Entry<String, double[]> e : sampleRowEstimates.entrySet()) {
            double ndv = estimates.containsKey(e.getKey()) ? estimates.get(e.getKey()).ndv() : 0;
            estimates.put(e.getKey(), new ExternalSampleEstimate(ndv, e.getValue()[0], e.getValue()[1]));
        }
        return estimates;
    }

    // A truncated sample of an unpartitioned table leaves a distinct count that only covers the sampled rows:
    // the sketch cannot be scaled, and the read path's extrapolation works over partitions, of which there is
    // one. The files the budget picked play the partitions' part instead, in hash buckets (see
    // SAMPLE_NDV_UNITS) - a hash pick, so a random order over the table's files - and the same occupancy model
    // and growth curve (StatisticsUtils#extrapolateSampledNdv) estimate the count over the whole table from how
    // it grew over them. One extra query over the sampled files, grouped by bucket. Best-effort: a failure leaves
    // the sampled count, which is what was stored before this existed.
    @VisibleForTesting
    void estimateSampleNdv(ConnectContext context, AnalyzeStatus analyzeStatus, long jobId)
            throws Exception {
        if (!(table.isIcebergTable() || hasHiddenFilePathColumn()) || !table.isUnPartitioned()
                || partitionNames.size() != 1 || truncatedPartitionScannedRows.isEmpty()) {
            return;
        }
        String partitionName = storedPartitionName(table, partitionNames.get(0), resolveNullValues(table));
        Long scannedRows = truncatedPartitionScannedRows.get(partitionName);
        Long totalRows = partitionTotalRowCounts.get(partitionName);
        List<String> columns = new ArrayList<>();
        for (int i = 0; i < columnNames.size(); i++) {
            Type type = columnTypes.get(i);
            if (type.canStatistic() && !type.isCollectionType()) {
                columns.add(columnNames.get(i));
            }
        }
        if (scannedRows == null || totalRows == null || scannedRows <= 0 || columns.isEmpty()) {
            return;
        }
        if (!fileUnitStats.isEmpty()) {
            sampleNdvEstimates = sampleNdvEstimatesFromFileUnits(columns, fileUnitStats, scannedRows, totalRows);
            LOG.info("[ExternalStats] sample ndv estimate from the collection query | jobId={} catalog={} db={} " +
                            "table={} scannedRows={} totalRows={} estimates={}", jobId, catalogName,
                    db.getOriginName(), table.getName(), scannedRows, totalRows, sampleNdvEstimates);
            return;
        }
        String sql = buildSampleNdvSQL(columns);
        // A KILL or an exhausted deadline ends the job as it would before any other query.
        checkCancelled(analyzeStatus);
        calculateAndSetRemainingTimeout(context, analyzeStatus);
        try {
            Long expectedDeltaVersion = expectedDeltaSnapshotVersion();
            if (!deltaVersionMatches(expectedDeltaVersion)) {
                LOG.info("[ExternalStats] sample ndv estimate skipped, Delta snapshot changed | jobId={} " +
                        "catalog={} db={} table={}", jobId, catalogName, db.getOriginName(), table.getName());
                return;
            }
            List<JsonArray> rows = executeRepoDQL(context, sql);
            if (!deltaVersionMatches(expectedDeltaVersion)) {
                LOG.info("[ExternalStats] sample ndv estimate skipped, Delta snapshot changed | jobId={} " +
                        "catalog={} db={} table={}", jobId, catalogName, db.getOriginName(), table.getName());
                return;
            }
            if (rows.isEmpty()) {
                return;
            }
            JsonArray row = rows.get(rows.size() - 1);
            sampleNdvEstimates = sampleNdvEstimatesFromRow(columns, row, scannedRows, totalRows);
            LOG.info("[ExternalStats] sample ndv estimate | jobId={} catalog={} db={} table={} units={} " +
                            "scannedRows={} totalRows={} estimates={}", jobId, catalogName, db.getOriginName(),
                    table.getName(), row.get(0).getAsLong(), scannedRows, totalRows, sampleNdvEstimates);
        } catch (Exception e) {
            LOG.warn("[ExternalStats] sample ndv estimate failed, keeping sampled counts | jobId={} catalog={} " +
                    "db={} table={}", jobId, catalogName, db.getOriginName(), table.getName(), e);
        }
    }

    // Runs a query against the statistics tables and returns its result rows. Restores the pipeline dop that
    // SimpleExecutor#executeDQL(String, ConnectContext) overwrites.
    protected static List<JsonArray> executeRepoDQL(ConnectContext context, String sql) {
        int pipelineDop = context.getSessionVariable().getPipelineDop();
        List<JsonArray> rows = new ArrayList<>();
        try (var guard = context.bindScope()) {
            context.setStartTime();
            List<TResultBatch> batches = SimpleExecutor.getRepoExecutor().executeDQL(sql, context);
            for (TResultBatch batch : ListUtils.emptyIfNull(batches)) {
                for (ByteBuffer buffer : batch.getRows()) {
                    String json = Unpooled.copiedBuffer(buffer).toString(StandardCharsets.UTF_8);
                    rows.add(JsonParser.parseString(json).getAsJsonObject().get("data").getAsJsonArray());
                }
            }
        } finally {
            context.getSessionVariable().setPipelineDop(pipelineDop);
        }
        return rows;
    }

    // Files are grouped into at most this many hash buckets, which act as the units: one HLL per column per
    // unit is what the query holds in memory, and per file that would be up to the files cap (1000) times the
    // column count times a 16 KB sketch. A bucket is a random set of files, so the units stay a random order
    // over the table.
    static final int SAMPLE_NDV_UNITS = 64;

    // One row: the number of units, then how many fall in the hash-picked third and two thirds, then per column
    // the distinct count over all units, over the third, over the two thirds, and the sum of the per-unit
    // distinct counts.
    @VisibleForTesting
    String buildSampleNdvSQL(List<String> columns) {
        List<String> projection = new ArrayList<>();
        List<String> perUnit = new ArrayList<>();
        List<String> outer = new ArrayList<>();
        outer.add("count(*)");
        outer.add("sum(if(g % 3 < 1, 1, 0))");
        outer.add("sum(if(g % 3 < 2, 1, 0))");
        for (int i = 0; i < columns.size(); i++) {
            String h = "h" + i;
            projection.add(StatisticUtils.quoting(table, columns.get(i)) + " AS c" + i);
            perUnit.add("hll_raw_agg(hll_hash(c" + i + ")) AS " + h);
            // hll_cardinality: the result fields are parsed as numbers, not sketches.
            outer.add("hll_cardinality(hll_union_agg(" + h + "))");
            outer.add("hll_cardinality(hll_union_agg(if(g % 3 < 1, " + h + ", NULL)))");
            outer.add("hll_cardinality(hll_union_agg(if(g % 3 < 2, " + h + ", NULL)))");
            outer.add("sum(hll_cardinality(" + h + "))");
        }
        return "WITH per_unit AS (SELECT g, " + Joiner.on(", ").join(perUnit) +
                " FROM (SELECT abs(murmur_hash3_32(`" + IcebergTable.FILE_PATH + "`)) % " + SAMPLE_NDV_UNITS +
                " AS g, " + Joiner.on(", ").join(projection) +
                " FROM `" + catalogName + "`.`" + db.getOriginName() + "`.`" + table.getName() + "`) t GROUP BY g) " +
                "SELECT " + Joiner.on(", ").join(outer) + " FROM per_unit";
    }

    // The sampled units stand in for partitions: P units were read, the table holds about P * total / scanned
    // units' worth of rows.
    @VisibleForTesting
    static Map<String, Double> sampleNdvEstimatesFromFileUnits(List<String> columns, Map<String, double[]> stats,
                                                               long scannedRows, long totalRows) {
        Map<String, Double> estimates = new LinkedHashMap<>();
        for (String column : columns) {
            double[] u = stats.get(column);
            if (u == null || u[0] <= 0 || totalRows <= scannedRows) {
                continue;
            }
            int totalUnits = (int) Math.min(Integer.MAX_VALUE, Math.round(u[0] * ((double) totalRows / scannedRows)));
            double estimate = StatisticsUtils.extrapolateSampledNdv(u[3], u[6], (int) u[0], u[4], (long) u[1], u[5],
                    (long) u[2], totalUnits);
            if (estimate > u[3]) {
                estimates.put(column, estimate);
            }
        }
        return estimates;
    }

    static Map<String, Double> sampleNdvEstimatesFromRow(List<String> columns, JsonArray row, long scannedRows,
                                                         long totalRows) {
        long units = row.get(0).getAsLong();
        long thirdUnits = row.get(1).getAsLong();
        long twoThirdsUnits = row.get(2).getAsLong();
        if (units <= 0 || totalRows <= scannedRows) {
            return Collections.emptyMap();
        }
        int totalUnits = (int) Math.min(Integer.MAX_VALUE,
                Math.round(units * ((double) totalRows / scannedRows)));
        Map<String, Double> estimates = new LinkedHashMap<>();
        for (int i = 0; i < columns.size(); i++) {
            int base = 3 + i * 4;
            double merged = asDouble(row.get(base));
            double third = asDouble(row.get(base + 1));
            double twoThirds = asDouble(row.get(base + 2));
            double perUnitSum = asDouble(row.get(base + 3));
            double estimate = StatisticsUtils.extrapolateSampledNdv(merged, perUnitSum, (int) units, third,
                    thirdUnits, twoThirds, twoThirdsUnits, totalUnits);
            if (estimate > merged) {
                estimates.put(columns.get(i), estimate);
            }
        }
        return estimates;
    }

    private static double asDouble(JsonElement e) {
        return e == null || e.isJsonNull() ? 0 : e.getAsDouble();
    }

    // Surfaces, in SHOW ANALYZE STATUS properties, whether the scan budget truncated the sample and how much of
    // the truncated partitions was actually read: the stored values are then extrapolated from that fraction,
    // which the job's FULL type alone does not say.
    private void reportScanCoverage(AnalyzeStatus analyzeStatus, long jobId) {
        Map<String, String> coverage = scanCoverageProperties(truncatedPartitionScannedRows, partitionTotalRowCounts);
        if (coverage.isEmpty()) {
            return;
        }
        Map<String, String> merged = new LinkedHashMap<>();
        if (analyzeStatus.getProperties() != null) {
            merged.putAll(analyzeStatus.getProperties());
        }
        merged.putAll(coverage);
        analyzeStatus.setProperties(merged);
        LOG.info("[ExternalStats] scan truncated | jobId={} catalog={} db={} table={} {}",
                jobId, catalogName, db.getOriginName(), table.getName(), coverage);
    }

    // Package-private for unit testing. Empty when no partition was truncated.
    static Map<String, String> scanCoverageProperties(Map<String, Long> truncatedScannedRows,
                                                      Map<String, Long> totalRowCounts) {
        if (truncatedScannedRows.isEmpty()) {
            return Collections.emptyMap();
        }
        long scanned = 0;
        long total = 0;
        for (Map.Entry<String, Long> e : truncatedScannedRows.entrySet()) {
            scanned += e.getValue();
            total += totalRowCounts.getOrDefault(e.getKey(), e.getValue());
        }
        Map<String, String> props = new LinkedHashMap<>();
        props.put(StatsConstants.EXTERNAL_ANALYZE_SCAN_TRUNCATED_PARTITIONS,
                String.valueOf(truncatedScannedRows.size()));
        props.put(StatsConstants.EXTERNAL_ANALYZE_SCANNED_ROWS, String.valueOf(scanned));
        props.put(StatsConstants.EXTERNAL_ANALYZE_TRUNCATED_TOTAL_ROWS, String.valueOf(total));
        props.put(StatsConstants.EXTERNAL_ANALYZE_SCAN_RATIO,
                String.format(Locale.ROOT, "%.4f", total > 0 ? (double) scanned / total : 1.0));
        return props;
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

    // Deletes the statistics of partitions that no longer exist in the table. Nothing else removes them: a
    // later collection only rewrites the partitions it collects, while the read path aggregates every row of
    // the table, so a dropped partition's rows keep inflating NDV and row count and pin min/max to its values.
    //
    // A partition is deleted only when it is missing from the table's partition list, listed here after the
    // collection, AND none of its rows was written within
    // Config.connector_table_analyze_dropped_partition_stats_grace_second. The grace covers a list that lags the
    // table (connector caches) and a concurrent job that just collected a partition this list does not have yet.
    //
    // Only this job's columns are cleaned: the job commits (and so refreshes the statistics cache for) exactly
    // these columns, so deleting another column's rows would leave its cached statistics stale.
    //
    // It is best-effort and errs on the side of keeping rows, which a later collection cleans up: it skips after
    // a tolerated failure (not every column is committed, and resume records may still name the partitions),
    // when the analyze is cancelled, and when the partition list cannot be obtained or is empty. A failure must
    // never fail the job. Rare races (a dropped partition reappearing between the lookup and the DELETE) are
    // accepted; such rows are collected again later.
    protected void cleanupDroppedPartitionStats(ConnectContext context, long jobId) {
        long graceSeconds = Config.connector_table_analyze_dropped_partition_stats_grace_second;
        if (graceSeconds <= 0 || table.isUnPartitioned() || hasToleratedFailures() || isAnalyzeCancelled(jobId)) {
            return;
        }
        try {
            List<String> livePartitionNames = listLivePartitionNames();
            if (livePartitionNames == null || livePartitionNames.isEmpty()) {
                return;
            }
            StatisticExecutor executor = new StatisticExecutor();
            List<String> dropped = ExternalDroppedPartitionStats.findDroppedPartitions(context, executor, table,
                    livePartitionNames, columnNames, graceSeconds);
            if (dropped.isEmpty()) {
                return;
            }
            ExternalDroppedPartitionStats.DeleteResult result =
                    ExternalDroppedPartitionStats.deleteInBatches(context, executor, table, dropped, columnNames);
            int batches = result.batches;
            int failedBatches = result.failedBatches;
            if (failedBatches > 0) {
                LOG.warn("[ExternalStats] dropped partition stats cleanup partially failed | jobId={} catalog={} " +
                                "db={} table={} droppedPartitions={} batches={} failedBatches={}",
                        jobId, catalogName, db.getOriginName(), table.getName(), dropped.size(), batches,
                        failedBatches);
            } else {
                LOG.info("[ExternalStats] dropped partition stats cleaned up | jobId={} catalog={} db={} table={} " +
                                "droppedPartitions={} batches={}",
                        jobId, catalogName, db.getOriginName(), table.getName(), dropped.size(), batches);
            }
        } catch (Exception e) {
            LOG.warn("[ExternalStats] dropped partition stats cleanup failed | jobId={} catalog={} db={} table={}",
                    jobId, catalogName, db.getOriginName(), table.getName(), e);
        }
    }

    // The table's complete partition list. Usually served from the connector's metadata cache, which the
    // collection has just refreshed.
    protected List<String> listLivePartitionNames() {
        return ExternalDroppedPartitionStats.listLivePartitionNames(table);
    }

    private static boolean isAnalyzeCancelled(long jobId) {
        return GlobalStateMgr.getCurrentState().getAnalyzeMgr().isAnalyzeCancelled(jobId);
    }

    protected List<CollectTask> buildCollectSQLList(int parallelism) {
        return buildCollectSQLListForColumns(partitionNames, columnNames, columnTypes, parallelism);
    }

    // Builds one CTE query per (partition, column-batch) for the given partitions/columns. Extracted out
    // of buildCollectSQLList so ExternalSampleStatisticsCollectJob can independently scan direct-value
    // partition columns (see StatisticUtils#isDirectValuePartitionColumn) across every partition while
    // non-partition columns stay within the sampled subset - see its buildCollectSQLList override.
    //
    // Collect a partition in a single scan by wrapping the read in a CTE (base_cte_table) shared by every
    // column's aggregate branch. Columns are split into groups so a wide table does not build one CTE
    // multicast to hundreds of consumers (inflating query/plan size and the memory held for the
    // materialized partition); each group scans the partition once, so total scans are
    // partitions x ceil(columns / columnsPerScan). The group size mirrors the internal sample path
    // (ColumnSampleManager.splitPrimitiveTypeStats): max(2, statistic_collect_parallelism), i.e. at least
    // two columns share a scan. Each group is a self-contained CTE query and two CTE queries cannot be
    // UNION ALL'd (one WITH per statement), so each group is its own task; parallelism only sets
    // per-query pipeline dop in the execute loop.
    protected List<CollectTask> buildCollectSQLListForColumns(List<String> partitionsToScan,
                                                              List<String> scanColumnNames,
                                                              List<Type> scanColumnTypes, int parallelism) {
        if (scanColumnNames.isEmpty()) {
            return Collections.emptyList();
        }
        int columnsPerScan = Math.max(2, parallelism);
        List<CollectTask> tasks = new ArrayList<>();
        List<String> singlePartitions = new ArrayList<>();
        for (List<String> batch : batchSmallPartitions(partitionsToScan)) {
            if (batch.size() == 1) {
                singlePartitions.add(batch.get(0));
                continue;
            }
            List<String> batchColumns = new ArrayList<>();
            List<Type> batchTypes = new ArrayList<>();
            for (int i = 0; i < scanColumnNames.size(); i++) {
                boolean done = true;
                for (String partitionName : batch) {
                    done &= alreadyCollectedForEveryColumn(partitionName, scanColumnNames.subList(i, i + 1));
                }
                if (done) {
                    continue;
                }
                batchColumns.add(scanColumnNames.get(i));
                batchTypes.add(scanColumnTypes.get(i));
            }
            if (batchColumns.isEmpty()) {
                skippedResumedTasks++;
                continue;
            }
            tasks.add(new CollectTask(batch, Lists.newArrayList(batchColumns), useAggregateShape()
                    ? buildAggregateThenUnpivotSQL(table, batch, batchColumns, batchTypes)
                    : buildPartitionsGroupedCTESQL((IcebergTable) table, batch, batchColumns, batchTypes)));
        }
        // The aggregate shape does not fan rows out per column, so it has no reason to split columns into groups.
        if (useAggregateShape()) {
            columnsPerScan = scanColumnNames.size();
        }
        for (String partitionName : singlePartitions) {
            if (DO_NOT_COLLECT_PARTITIONS.contains(partitionName)) {
                LOG.info("Skip collect full statistics for partition: {} in table: {}",
                        partitionName, table.getName());
                continue;
            }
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
            }
        }

        if (skippedResumedTasks > 0) {
            LOG.info("[ExternalStats] resuming an incomplete collection | catalog={} db={} table={} " +
                            "skippedQueries={} remainingQueries={}", catalogName, db.getOriginName(),
                    table.getName(), skippedResumedTasks, tasks.size());
        }
        return tasks;
    }

    // Groups small partitions so one query collects several of them, grouped by partition, instead of one
    // query each: a query costs ~0.1 s of planning and scheduling no matter how few rows it reads, which for a
    // table of small partitions is most of the job. A group stays within the rows cap by the metadata row
    // counts, so its scan is no bigger than the budget already allows one query. Partitions without a known
    // count, the empty ones, and anything not Iceberg keep one query each.
    private List<List<String>> batchSmallPartitions(List<String> partitionsToScan) {
        List<String> toScan = new ArrayList<>();
        for (String partitionName : partitionsToScan) {
            if (DO_NOT_COLLECT_PARTITIONS.contains(partitionName)) {
                LOG.info("Skip collect full statistics for partition: {} in table: {}",
                        partitionName, table.getName());
                continue;
            }
            toScan.add(partitionName);
        }
        boolean canBatch = table.isIcebergTable() && !table.isUnPartitioned()
                && partitionsSafeToBatch((IcebergTable) table);
        return packPartitions(toScan, canBatch ? partitionTotalRowCounts : Collections.emptyMap(),
                partitionScanSizes, Config.connector_table_analyze_partitions_per_query, resolvedScanRowsCap,
                resolvedScanFilesCap, resolvedScanBytesCap);
    }

    // A batched query tells its partitions apart row by row in the backend (a CASE over the partitions'
    // predicates, first match wins), where a single-partition query reads each partition on its own. That only
    // gives the same rows per partition when no two partitions overlap, which holds within one partition spec;
    // after evolution a partition of an older spec can contain those of a newer one (year=2025 vs
    // month=2025-01).
    //
    // Trade-off: a table with more than one spec reads one partition per query, as before batching existed. We
    // give up the per-query saving there rather than split overlapping rows in the backend, since evolved tables
    // are a small share and a wrong attribution silently skews per-partition stats. Reading the overlapping
    // partitions one by one still counts their shared rows once per spec; that over-count predates batching and
    // is left as it is.
    @VisibleForTesting
    static boolean partitionsSafeToBatch(IcebergTable table) {
        return table.getNativeTable().specs().size() == 1;
    }

    // Packs partitions in order into groups whose summed metadata rows, files and bytes stay within the caps,
    // with at most maxPerQuery partitions each. A partition goes alone when its sizes are unknown or empty,
    // or when it alone takes more than half of a cap (it would leave little room, and a big partition is
    // better read on its own anyway). With no rows cap, or maxPerQuery <= 1, every partition goes alone.
    @VisibleForTesting
    static List<List<String>> packPartitions(List<String> partitions, Map<String, Long> rowCounts,
                                             Map<String, long[]> scanSizes, int maxPerQuery, long rowsCap,
                                             long filesCap, long bytesCap) {
        boolean canBatch = maxPerQuery > 1 && rowsCap > 0;
        List<List<String>> batches = new ArrayList<>();
        List<String> current = new ArrayList<>();
        long currentRows = 0;
        long currentFiles = 0;
        long currentBytes = 0;
        for (String partitionName : partitions) {
            Long rows = rowCounts.get(partitionName);
            long[] size = scanSizes.get(partitionName);
            // The scan enforces the rows cap on pre-delete data-file rows, so pack by those when they are known.
            if (rows != null && size != null && size.length > 2 && size[2] > rows) {
                rows = size[2];
            }
            if (!canBatch || rows == null || rows <= 0 || size == null || size[0] <= 0
                    || rows > rowsCap / 2 || !withinCap(size[0], filesCap / 2) || !withinCap(size[1], bytesCap / 2)) {
                batches.add(Collections.singletonList(partitionName));
                continue;
            }
            if (current.size() >= maxPerQuery || currentRows + rows > rowsCap
                    || !withinCap(currentFiles + size[0], filesCap) || !withinCap(currentBytes + size[1], bytesCap)) {
                batches.add(current);
                current = new ArrayList<>();
                currentRows = 0;
                currentFiles = 0;
                currentBytes = 0;
            }
            current.add(partitionName);
            currentRows += rows;
            currentFiles += size[0];
            currentBytes += size[1];
        }
        if (!current.isEmpty()) {
            batches.add(current);
        }
        return batches;
    }

    // A cap <= 0 is off.
    private static boolean withinCap(long value, long cap) {
        return cap <= 0 || value <= cap;
    }

    private static final String PARTITION_NAME_COLUMN = "__sr_stats_partition_name";

    // Like buildPartitionCTESQL over several partitions at once: the CTE tags each row with the name of the
    // partition it belongs to, and every column's aggregate groups by that name, so the output rows are the
    // same (partition, column) rows the single-partition queries return.
    private String buildPartitionsGroupedCTESQL(IcebergTable table, List<String> batchPartitions,
                                                List<String> batchColumnNames, List<Type> batchColumnTypes) {
        StringBuilder caseExpr = new StringBuilder("CASE");
        List<String> predicates = new ArrayList<>();
        for (String partitionName : batchPartitions) {
            String predicate = "(" + Joiner.on(" AND ").join(generatePartitionPredicatesForIcebergTable(table,
                    partitionName)) + ")";
            predicates.add(predicate);
            caseExpr.append(" WHEN ").append(predicate).append(" THEN '")
                    .append(StringEscapeUtils.escapeSql(partitionName)).append("'");
        }
        caseExpr.append(" END");

        // With identity partitions only, group by the partition columns themselves and name each group once
        // (the CASE over a group's key), instead of evaluating the CASE on every row.
        List<String> keyColumns = identityKeyColumns(table, batchPartitions);
        List<String> projection = new ArrayList<>();
        String groupBy;
        String nameExpr;
        if (keyColumns != null) {
            for (String keyColumn : keyColumns) {
                projection.add(StatisticUtils.quoting(table, keyColumn));
            }
            groupBy = Joiner.on(", ").join(projection);
            nameExpr = caseExpr.toString();
        } else {
            projection.add(caseExpr + " AS " + PARTITION_NAME_COLUMN);
            groupBy = PARTITION_NAME_COLUMN;
            nameExpr = PARTITION_NAME_COLUMN;
        }
        List<String> unionSelects = new ArrayList<>();
        for (int i = 0; i < batchColumnNames.size(); i++) {
            Type columnType = batchColumnTypes.get(i);
            String quoted = StatisticUtils.quoting(table, batchColumnNames.get(i));
            if (columnType.canStatistic() && !columnType.isCollectionType() && !projection.contains(quoted)) {
                projection.add(quoted);
            }
            unionSelects.add(buildColumnSelectFromCTE(table, nameExpr, batchColumnNames.get(i), columnType, true)
                    + " GROUP BY " + groupBy);
        }

        VelocityContext context = new VelocityContext();
        context.put("catalogName", this.catalogName);
        context.put("dbName", db.getOriginName());
        context.put("tableName", table.getName());
        context.put("projection", Joiner.on(", ").join(projection));
        context.put("partitionPredicate", Joiner.on(" OR ").join(predicates));
        context.put("unionSelects", Joiner.on(" UNION ALL ").join(unionSelects));
        return build(context, BATCH_FULL_STATISTIC_CTE_TEMPLATE);
    }

    // Source columns of the partition fields when every partition of the batch is under specs whose fields are
    // all identity on the same columns, else null.
    private List<String> identityKeyColumns(IcebergTable table, List<String> batchPartitions) {
        List<String> keyColumns = null;
        List<PartitionInfo> infos = IcebergPartitionTraits.build(table).getPartitions(batchPartitions);
        for (PartitionInfo info : infos) {
            PartitionSpec spec = table.getNativeTable().specs().get(((Partition) info).getSpecId());
            if (spec == null) {
                return null;
            }
            List<String> columns = new ArrayList<>();
            for (PartitionField field : spec.fields()) {
                if (field.transform().isVoid()) {
                    continue;
                }
                if (!field.transform().isIdentity()) {
                    return null;
                }
                columns.add(spec.schema().findColumnName(field.sourceId()));
            }
            if (columns.isEmpty() || (keyColumns != null && !keyColumns.equals(columns))) {
                return null;
            }
            keyColumns = columns;
        }
        return keyColumns;
    }

    // True when every column of this query already has this partition from an earlier run of a collection
    // that never finished, so reading it again would spend the budget on work already done.
    //
    // Only columns whose recorded coverage is short are resumable (see resumeAlreadyCollectedByColumn):
    // for any other column this run is a refresh and must read every partition it asked for, and one such
    // column in the group is enough to keep the query. The rows the skipped partitions already have stay
    // valid - the metadata committed at the end unions this run's partitions with the recorded ones, so
    // the coverage it describes is the rows that exist, not just the rows this run wrote. A resumed column
    // becomes complete once its missing partitions are filled in, after which the ordinary interval
    // refresh re-reads all of them, so nothing stays stale indefinitely.
    private boolean alreadyCollectedForEveryColumn(String partitionName, List<String> batchColumnNames) {
        if (resumeAlreadyCollectedByColumn.isEmpty()) {
            return false;
        }
        long partitionHash = Hashing.murmur3_128().hashUnencodedChars(partitionName).asLong();
        for (String columnName : batchColumnNames) {
            Set<Long> collected = resumeAlreadyCollectedByColumn.get(columnName);
            if (collected == null || !collected.contains(partitionHash)) {
                return false;
            }
        }
        return true;
    }

    // Reads the committed metadata - in memory, not from the connector - and works out which partitions
    // this run may leave alone, per column. Called once, before the query list is built.
    protected void resolveResumableCollectedPartitions() {
        ExternalBasicStatsMeta basicStatsMeta = GlobalStateMgr.getCurrentState().getAnalyzeMgr()
                .getExternalTableBasicStatsMeta(catalogName, db.getFullName(), table.getName());
        if (basicStatsMeta == null) {
            return;
        }
        Map<String, Set<Long>> resumable = Maps.newHashMap();
        for (String columnName : columnNames) {
            ColumnStatsMeta columnStatsMeta = basicStatsMeta.getColumnStatsMetaMap().get(columnName);
            if (columnStatsMeta != null && columnStatsMeta.isCoverageIncomplete()) {
                resumable.put(columnName, columnStatsMeta.getSampledPartitionsHashValue());
            }
        }
        resumeAlreadyCollectedByColumn = resumable;
    }

    // Builds one CTE query that collects `batchColumnNames` of a single partition in a shared scan.
    private String buildPartitionCTESQL(Table table, String partitionName, List<String> batchColumnNames,
                                        List<Type> batchColumnTypes) {
        Collection<String> nullValues = resolveNullValues(table);
        String partitionPredicate = table.isUnPartitioned() ? "1=1" :
                Joiner.on(" AND ").join(generatePartitionPredicates(table, partitionName, nullValues));

        // CTE projection: only the columns in this group actually read by an aggregate (statable,
        // non-collection). Non-statable columns emit constant sketches and need nothing beyond COUNT(1).
        List<String> projection = new ArrayList<>();
        List<String> unionSelects = new ArrayList<>();
        for (int i = 0; i < batchColumnNames.size(); i++) {
            Type columnType = batchColumnTypes.get(i);
            if (columnType.canStatistic() && !columnType.isCollectionType()) {
                projection.add(StatisticUtils.quoting(table, batchColumnNames.get(i)));
            }
            unionSelects.add(buildColumnSelectFromCTE(table, partitionName, batchColumnNames.get(i), columnType));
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

    // A partition name as the collection stores it. Iceberg names are taken as they are (a value with an
    // apostrophe is a valid name); other connectors use the normalized name, in which null values are spelled out.
    @VisibleForTesting
    static String storedPartitionName(Table table, String partitionName, Collection<String> nullValues) {
        return table.isIcebergTable() ? partitionName
                : PartitionUtil.normalizePartitionName(partitionName, table.getPartitionColumnNames(), nullValues);
    }

    // The partition_name the rows of a partition are written under: storedPartitionName, hashed when it is too long
    // for the key (StatisticUtils#toStoredPartitionName).
    public static String partitionNameKey(Table table, String partitionName) {
        return StatisticUtils.toStoredPartitionName(storedPartitionName(table, partitionName, resolveNullValues(table)));
    }

    // A partition name as a SQL string literal.
    @VisibleForTesting
    static String partitionNameLiteral(Table table, String partitionName, Collection<String> nullValues) {
        return "'" + StringEscapeUtils.escapeSql(storedPartitionName(table, partitionName, nullValues)) + "'";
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
    // Delta uses the separate NDV query only when the sample was actually truncated (the collection query stays
    // a plain aggregation, avoiding the file-bucket aggregation for tables that fit the budget).
    private boolean collectsFileUnits() {
        return table.isIcebergTable() && table.isUnPartitioned() && resolvedScanRowsCap > 0;
    }

    // Delta Lake exposes the scanned file's path as a hidden _file column; a Delta view that narrows the schema
    // (e.g. a governed catalog's authorized projection) does not carry it, so the file-unit estimate is skipped
    // there rather than referring to a column the table does not have.
    private boolean hasHiddenFilePathColumn() {
        if (!table.isDeltalakeTable()) {
            return false;
        }
        Column filePath = table.getColumn(DeltaLakeTable.FILE_PATH);
        return filePath != null && filePath.isHidden();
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
        String head = "SELECT cast(" + StatsConstants.STATISTIC_EXTERNAL_VERSION + " as INT), "
                + partitionNameLiteral(table, partitionName, resolveNullValues(table)) + ", ";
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

    private String buildColumnSelectFromCTE(Table table, String partitionName, String columnName, Type columnType) {
        return buildColumnSelectFromCTE(table, partitionName, columnName, columnType, false);
    }

    // isNameExpr: partitionName is a SQL expression yielding each row's partition name, not a name.
    private String buildColumnSelectFromCTE(Table table, String partitionName, String columnName, Type columnType,
                                            boolean isNameExpr) {
        VelocityContext context = new VelocityContext();

        String columnNameStr = StringEscapeUtils.escapeSql(columnName);
        String quoteColumnName = StatisticUtils.quoting(table, columnName);
        Collection<String> nullValues = resolveNullValues(table);

        context.put("version", StatsConstants.STATISTIC_EXTERNAL_VERSION);
        context.put("partitionNameExpr", isNameExpr ? partitionName
                : partitionNameLiteral(table, partitionName, nullValues));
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

    static Collection<String> resolveNullValues(Table table) {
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
                partitionPredicate.add(partitionEquals(table, partitionColumnName, partitionValue));
            }
        }
        return partitionPredicate;
    }

    // `col = value` for one partition column.
    //
    // An integer partition column gets an unquoted literal. Quoting it makes the comparison
    // string-to-string, and where the implicit cast that resolves it lands decides whether the partition
    // is pruned and whether the file's min/max can be used at all - and if it lands on the column, the
    // query reads what it should have skipped, or aggregates over the wrong rows and stores the answer as
    // this partition's statistics. Nothing about the collection would look wrong afterwards.
    //
    // Everything else stays a quoted literal, which is correct for strings and folds cleanly for dates.
    // A partition value is data, so it is escaped: an unescaped quote in one would otherwise produce SQL
    // that does not parse, or parses into something else.
    private String partitionEquals(Table table, String partitionColumnName, String partitionValue) {
        Column column = table.getColumn(partitionColumnName);
        return StatisticUtils.quoting(partitionColumnName) + " = "
                + partitionValueLiteral(column == null ? null : column.getType(), partitionValue);
    }

    @VisibleForTesting
    static String partitionValueLiteral(Type columnType, String partitionValue) {
        if (columnType != null && columnType.isIntegerType() && isDecimalInteger(partitionValue)) {
            return partitionValue;
        }
        return "'" + SqlUtils.escapeSqlString(partitionValue) + "'";
    }

    // Only a plain decimal integer may be emitted unquoted; anything else - a hive null marker, a value
    // that does not match its declared type - keeps the quoted form, which parses whatever it is.
    private static boolean isDecimalInteger(String value) {
        if (StringUtils.isEmpty(value)) {
            return false;
        }
        int start = (value.charAt(0) == '-' || value.charAt(0) == '+') ? 1 : 0;
        if (start == value.length()) {
            return false;
        }
        for (int i = start; i < value.length(); i++) {
            if (!Character.isDigit(value.charAt(i))) {
                return false;
            }
        }
        return true;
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
                partitionPredicate.add(partitionEquals(table, partitionColumnName, partitionValue));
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

        Long expectedDeltaVersion = partitionTotalRowCounts.isEmpty() ? null : expectedDeltaSnapshotVersion();
        checkDeltaSnapshotUnchanged(expectedDeltaVersion);
        List<TStatisticData> dataList = executor.executeStatisticDQL(context, sql);
        checkDeltaSnapshotUnchanged(expectedDeltaVersion);

        String hashedTableUuid = StatisticUtils.hashTableUuidForPkStorage(table.getUUID());
        Map<String, String> markers = fileUnitMarkers.getOrDefault(sql, Collections.emptyMap());
        for (TStatisticData data : dataList) {
            String markedColumn = markers.get(data.getColumnName());
            if (markedColumn != null) {
                String[] units = data.getMax().split(",");
                fileUnitStats.put(markedColumn, new double[] {
                        Double.parseDouble(units[0]), Double.parseDouble(units[1]), Double.parseDouble(units[2]),
                        Double.parseDouble(data.getMin()), data.getDataSize(), data.getNullCount(),
                        data.getRowCount()});
                continue;
            }
            // Extrapolate a bounded-cost truncated sample back to the full partition. No-op (scale=1) when the
            // partition was not truncated or its total is unknown.
            ScaledStats scaled = scaleStatisticData(data);

            List<String> params = Lists.newArrayList();
            List<Expr> row = Lists.newArrayList();
            // Only the key written is hashed: the job and its queries keep addressing the partition by its name.
            String keyPartitionName = StatisticUtils.toStoredPartitionName(data.getPartitionName());

            params.add("'" + hashedTableUuid + "'");
            params.add("'" + StringEscapeUtils.escapeSql(keyPartitionName) + "'");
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
            row.add(new StringLiteral(keyPartitionName));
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
                } else if (isSharedMemoryExhausted(errorMessage)) {
                    // Same transient condition the collection queries wait out, hitting the write instead of
                    // the read: the backend is out of memory because of something else, and this insert is a
                    // few hundred small rows. Failing here is the worst moment to fail - every partition has
                    // already been collected and is sitting in this buffer, so giving up throws away the whole
                    // job's work. The buffer is only cleared on success, so retrying resends exactly the same
                    // rows.
                    // Same escalation as the collection queries: waiting the same short interval five times
                    // over is not what a backend under memory pressure needs, and retryBackoffMillis holds
                    // the last step once the attempts outrun the schedule.
                    long backoffMs = retryBackoffMillis(count);
                    LOG.warn("[ExternalStats] backend out of memory on statistics insert, retrying | rows={} " +
                            "attempt={} backoffMs={}", rowsBuffer.size(), count + 1, backoffMs);
                    if (!awaitBackendMemory(backoffMs)) {
                        // Out of waiting budget: the shortage is not passing, so stop here rather than
                        // spend the job's remaining deadline on a write that keeps being rejected.
                        throw new DdlException(errorMessage);
                    }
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
