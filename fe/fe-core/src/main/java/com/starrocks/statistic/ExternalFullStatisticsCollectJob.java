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

import java.time.LocalDateTime;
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

    // When this job was built, which is right after its partition list was read (see
    // StatisticsCollectJobFactory#createExternalFullStatsJob). The statistics it commits are stamped with this
    // time, not with when the job ended: the next incremental run only collects partitions modified after the
    // stamp, so a partition committed while this job was queued or running - and therefore missing from its
    // list - would otherwise be skipped until it changed again.
    private final LocalDateTime createTime = LocalDateTime.now();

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
            }

            String sql = Joiner.on(" UNION ALL ").join(sqlUnion);

            collectStatisticSync(sql, context, analyzeStatus);
            finishedSQLNum++;
            analyzeStatus.setProgress(finishedSQLNum * 100 / totalCollectSQL);
            GlobalStateMgr.getCurrentState().getAnalyzeMgr().replayAddAnalyzeStatus(analyzeStatus);
        }

        flushInsertStatisticsData(context, true);
        cleanupStaleRawKeyedRows(context, jobId);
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

<<<<<<< HEAD
    private String buildBatchCollectFullStatisticSQL(Table table, String partitionName, String columnName,
                                                     Type columnType) {
        StringBuilder builder = new StringBuilder();
=======
    // Groups small partitions so one query collects several of them, grouped by partition, instead of one
    // query each: a query costs ~0.1 s of planning and scheduling no matter how few rows it reads, which for a
    // table of small partitions is most of the job. A group stays within the rows cap by the metadata row
    // counts, so its scan is no bigger than the budget already allows one query. Partitions without a known
    // count, the empty ones, and those of a connector that cannot batch keep one query each.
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
        boolean canBatch = !table.isUnPartitioned() && collectTraits.canBatchPartitions();
        return packPartitions(toScan, canBatch ? partitionTotalRowCounts : Collections.emptyMap(),
                partitionScanSizes, Config.connector_table_analyze_partitions_per_query, resolvedScanRowsCap,
                resolvedScanFilesCap, resolvedScanBytesCap);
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
    private String buildPartitionsGroupedCTESQL(Table table, List<String> batchPartitions,
                                                List<String> batchColumnNames, List<Type> batchColumnTypes) {
        StringBuilder caseExpr = new StringBuilder("CASE");
        List<String> predicates = new ArrayList<>();
        for (String partitionName : batchPartitions) {
            String predicate = "(" + Joiner.on(" AND ").join(generatePartitionPredicates(partitionName,
                    resolveNullValues(table))) + ")";
            predicates.add(predicate);
            caseExpr.append(" WHEN ").append(predicate).append(" THEN '")
                    .append(SqlUtils.escapeSqlString(partitionName)).append("'");
        }
        caseExpr.append(" END");

        // With identity partitions only, group by the partition columns themselves and name each group once
        // (the CASE over a group's key), instead of evaluating the CASE on every row.
        List<String> keyColumns = collectTraits.identityKeyColumns(batchPartitions);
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
                Joiner.on(" AND ").join(generatePartitionPredicates(partitionName, nullValues));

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
        return table.keepsListedPartitionNames() ? partitionName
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
        return "'" + SqlUtils.escapeSqlString(storedPartitionName(table, partitionName, nullValues)) + "'";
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
        if (!useAggregateShape() || !table.pinsSnapshotAcrossScans() || collectsFileUnits()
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
                Joiner.on(" AND ").join(generatePartitionPredicates(partitionName, nullValues));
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
                    Joiner.on(" AND ").join(generatePartitionPredicates(partitionName, nullValues));
            from = source + " WHERE " + predicate;
            nameExpr = partitionNameLiteral(table, partitionName, nullValues);
        } else {
            StringBuilder caseExpr = new StringBuilder("CASE");
            List<String> predicates = new ArrayList<>();
            for (String partitionName : batchPartitions) {
                String predicate = "(" + Joiner.on(" AND ").join(
                        generatePartitionPredicates(partitionName, nullValues)) + ")";
                predicates.add(predicate);
                caseExpr.append(" WHEN ").append(predicate).append(" THEN '")
                        .append(SqlUtils.escapeSqlString(partitionName)).append("'");
            }
            caseExpr.append(" END");
            String where = " WHERE " + Joiner.on(" OR ").join(predicates);
            List<String> keyColumns = collectTraits.identityKeyColumns(batchPartitions);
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

    // An unpartitioned table read under the rows cap may be truncated, and then its distinct counts are
    // estimated over file units (see estimateSampleNdv). Where the connector supports it, the collection query
    // itself yields what that needs; otherwise a separate query runs only when the sample was truncated.
    private boolean collectsFileUnits() {
        return collectTraits.fileUnitsInCollectionQuery() && table.isUnPartitioned() && resolvedScanRowsCap > 0;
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
        projection.add("abs(murmur_hash3_32(`" + collectTraits.fileUnitColumn() + "`)) % " + SAMPLE_NDV_UNITS
                + " AS g");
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
>>>>>>> c91e47a ([BugFix] Escape partition values and skip void fields in Iceberg ANALYZE partition predicates (#88180))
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
