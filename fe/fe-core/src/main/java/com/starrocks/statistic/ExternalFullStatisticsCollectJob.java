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
import com.starrocks.analysis.Expr;
import com.starrocks.analysis.IntLiteral;
import com.starrocks.analysis.StringLiteral;
import com.starrocks.analysis.TableName;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.Type;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.common.util.UUIDUtil;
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
import com.starrocks.qe.OriginStatement;
import com.starrocks.qe.QueryState;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.ColumnDef;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.ValuesRelation;
import com.starrocks.thrift.TStatisticData;
import org.apache.commons.lang.StringEscapeUtils;
import org.apache.commons.lang.StringUtils;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.velocity.VelocityContext;

<<<<<<< HEAD
=======
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
>>>>>>> 7a2b480 ([BugFix] Collect external partitions committed while an incremental analyze runs, and bound partition lists in stats logs (#87598))
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static com.starrocks.connector.PartitionUtil.ICEBERG_DEFAULT_PARTITION;
import static com.starrocks.statistic.StatsConstants.EXTERNAL_FULL_STATISTICS_TABLE_NAME;

public class ExternalFullStatisticsCollectJob extends StatisticsCollectJob {
    private static final Logger LOG = LogManager.getLogger(ExternalFullStatisticsCollectJob.class);

    private static final String BATCH_FULL_STATISTIC_TEMPLATE = "SELECT cast($version as INT)" +
            ", '$partitionNameStr'" + // VARCHAR
            ", '$columnNameStr'" + // VARCHAR
            ", cast(COUNT(1) as BIGINT)" + // BIGINT
            ", cast($dataSize as BIGINT)" + // BIGINT
            ", $hllFunction" + // VARBINARY
            ", cast($countNullFunction as BIGINT)" + // BIGINT
            ", $maxFunction" + // VARCHAR
            ", $minFunction " + // VARCHAR
            " FROM `$catalogName`.`$dbName`.`$tableName` where $partitionPredicate";

    private final String catalogName;
    protected List<String> partitionNames;
    private final List<String> sqlBuffer = Lists.newArrayList();
    private final List<List<Expr>> rowsBuffer = Lists.newArrayList();
    // Skip collecting statistics for default partition in iceberg table,
    // because we can not generate partition predicates for it.
    private static final Set<String> DO_NOT_COLLECT_PARTITIONS = Set.of(ICEBERG_DEFAULT_PARTITION);

    // Conservative mirror of BE's primary_key_limit_size default (be/src/common/config.h) and its
    // per-field VARCHAR encoding overhead, used only to decide whether to log a warning below -
    // table_uuid is always hashed (StatisticUtils.hashTableUuidForPkStorage) regardless of this
    // estimate, so an inaccurate guess here never causes a correctness problem.
    private static final int EXTERNAL_STATS_PK_LIMIT_ESTIMATE = 128;
    private static final int PK_FIELD_OVERHEAD_ESTIMATE = 12;

<<<<<<< HEAD
=======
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

>>>>>>> 7a2b480 ([BugFix] Collect external partitions committed while an incremental analyze runs, and bound partition lists in stats logs (#87598))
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

    public LocalDateTime getCreateTime() {
        return createTime;
    }

    @Override
    public String getName() {
        return "ExternalFull";
    }

    @Override
    public void collect(ConnectContext context, AnalyzeStatus analyzeStatus) throws Exception {
        long jobId = analyzeStatus.getId();
        logIfRawKeyWouldExceedPkLimit(jobId);

        long finishedSQLNum = 0;
        int parallelism = Math.max(1, context.getSessionVariable().getStatisticCollectParallelism());
        List<List<String>> collectSQLList = buildCollectSQLList(parallelism);
        long totalCollectSQL = collectSQLList.size();

<<<<<<< HEAD
        // First, the collection task is divided into several small tasks according to the column name and partition,
        // and then the multiple small tasks are aggregated into several tasks
        // that will actually be run according to the configured parallelism, and are connected by union all
        // Because each union will run independently, if the number of unions is greater than the degree of parallelism,
        // dop will be set to 1 to meet the requirements of the degree of parallelism.
        // If the number of unions is less than the degree of parallelism,
        // dop should be adjusted appropriately to use enough cpu cores
        for (List<String> sqlUnion : collectSQLList) {
            if (sqlUnion.size() < parallelism) {
                context.getSessionVariable().setPipelineDop(parallelism / sqlUnion.size());
            } else {
                context.getSessionVariable().setPipelineDop(1);
=======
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
>>>>>>> 7a2b480 ([BugFix] Collect external partitions committed while an incremental analyze runs, and bound partition lists in stats logs (#87598))
            }

            String sql = Joiner.on(" UNION ALL ").join(sqlUnion);

            collectStatisticSync(sql, context, analyzeStatus);
            finishedSQLNum++;
            analyzeStatus.setProgress(finishedSQLNum * 100 / totalCollectSQL);
            GlobalStateMgr.getCurrentState().getAnalyzeMgr().replayAddAnalyzeStatus(analyzeStatus);
        }

<<<<<<< HEAD
        flushInsertStatisticsData(context, true);
        cleanupStaleRawKeyedRows(context, jobId);
=======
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
>>>>>>> 7a2b480 ([BugFix] Collect external partitions committed while an incremental analyze runs, and bound partition lists in stats logs (#87598))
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
        if (GlobalStateMgr.getCurrentState().getAnalyzeMgr().isAnalyzeCancelled(jobId)) {
            return;
        }
        String rawTableUuid = table.getUUID();
        boolean ok = new StatisticExecutor().dropExternalStatRawPartitions(context, rawTableUuid, partitionNames, columnNames);
        if (!ok) {
            LOG.warn("[ExternalStats] failed to clean up stale raw-keyed rows | jobId={} catalog={} db={} table={}",
                    jobId, catalogName, db.getOriginName(), table.getName());
        }
    }

    protected List<List<String>> buildCollectSQLList(int parallelism) {
        List<String> totalQuerySQL = new ArrayList<>();
        for (String partitionName : partitionNames) {
            for (int i = 0; i < columnNames.size(); i++) {
                if (DO_NOT_COLLECT_PARTITIONS.contains(partitionName)) {
                    LOG.info("Skip collect full statistics for partition: {} in table: {}",
                            partitionName, table.getName());
                    continue;
                }
                totalQuerySQL.add(buildBatchCollectFullStatisticSQL(table, partitionName, columnNames.get(i),
                        columnTypes.get(i)));
            }
        }

        return Lists.partition(totalQuerySQL, parallelism);
    }

    private String buildBatchCollectFullStatisticSQL(Table table, String partitionName, String columnName,
                                                     Type columnType) {
        StringBuilder builder = new StringBuilder();
        VelocityContext context = new VelocityContext();

        String columnNameStr = StringEscapeUtils.escapeSql(columnName);
        String quoteColumnName = StatisticUtils.quoting(table, columnName);

        Collection<String> nullValues;
        if (table.isIcebergTable()) {
            nullValues = Collections.singleton(IcebergApiConverter.PARTITION_NULL_VALUE);
        } else if (table.isPaimonTable()) {
            nullValues = PaimonMetadata.PARTITION_NULL_VALUES;
        } else {
            nullValues = Collections.singleton(HiveMetaClient.PARTITION_NULL_VALUE);
        }

        context.put("version", StatsConstants.STATISTIC_EXTERNAL_VERSION);
        // all table now, partition later
        context.put("partitionNameStr", table.isIcebergTable() ? partitionName :
                PartitionUtil.normalizePartitionName(partitionName, table.getPartitionColumnNames(), nullValues));
        context.put("columnNameStr", columnNameStr);
        context.put("dataSize", fullAnalyzeGetDataSize(quoteColumnName, columnType));
        context.put("dbName", db.getOriginName());
        context.put("tableName", table.getName());
        context.put("catalogName", this.catalogName);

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

        if (table.isUnPartitioned()) {
            context.put("partitionPredicate", "1=1");
        } else {
            List<String> partitionPredicate = generatePartitionPredicates(table, partitionName, nullValues);
            context.put("partitionPredicate", Joiner.on(" AND ").join(partitionPredicate));
        }

        builder.append(build(context, BATCH_FULL_STATISTIC_TEMPLATE));
        return builder.toString();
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
        calculateAndSetRemainingTimeout(context, analyzeStatus);

        LOG.debug("statistics collect sql : " + sql);
        StatisticExecutor executor = new StatisticExecutor();

        // set default session variables for stats context
        setDefaultSessionVariable(context);

        List<TStatisticData> dataList = executor.executeStatisticDQL(context, sql);

        String hashedTableUuid = StatisticUtils.hashTableUuidForPkStorage(table.getUUID());
        for (TStatisticData data : dataList) {
            List<String> params = Lists.newArrayList();
            List<Expr> row = Lists.newArrayList();

            params.add("'" + hashedTableUuid + "'");
            params.add("'" + StringEscapeUtils.escapeSql(data.getPartitionName()) + "'");
            params.add("'" + StringEscapeUtils.escapeSql(data.getColumnName()) + "'");
            params.add("'" + catalogName + "'");
            params.add("'" + db.getOriginName() + "'");
            params.add("'" + table.getName() + "'");
            params.add(String.valueOf(data.getRowCount()));
            params.add(String.valueOf(data.getDataSize()));
            params.add("hll_deserialize(unhex('mockData'))");
            params.add(String.valueOf(data.getNullCount()));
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
            row.add(new IntLiteral(data.getRowCount(), Type.BIGINT)); // row count, 8 byte
            row.add(new IntLiteral((long) data.getDataSize(), Type.BIGINT)); // data size, 8 byte
            row.add(hllDeserialize(data.getHll())); // hll, 32 kB
            row.add(new IntLiteral(data.getNullCount(), Type.BIGINT)); // null count, 8 byte
            row.add(new StringLiteral(data.getMax())); // max, 200 byte
            row.add(new StringLiteral(data.getMin())); // min, 200 byte
            row.add(nowFn()); // update time, 8 byte

            rowsBuffer.add(row);
            sqlBuffer.add("(" + String.join(", ", params) + ")");
        }
        flushInsertStatisticsData(context, false);
    }

    private void flushInsertStatisticsData(ConnectContext context, boolean force) throws Exception {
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
                if (StringUtils.contains(context.getState().getErrorMessage(), "Too many versions")) {
                    Thread.sleep(Config.statistic_collect_too_many_version_sleep);
                    count++;
                } else {
                    throw new DdlException(context.getState().getErrorMessage());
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
        InsertStmt insert = new InsertStmt(new TableName("_statistics_", "external_column_statistics"), qs);
        insert.setTargetColumnNames(targetColumnNames);
        insert.setOrigStmt(new OriginStatement(sql, 0));
        return insert;
    }
}
