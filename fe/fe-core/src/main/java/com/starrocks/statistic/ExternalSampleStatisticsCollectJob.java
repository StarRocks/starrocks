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
import com.google.common.collect.Maps;
import com.google.gson.JsonArray;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.common.util.SqlUtils;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.connector.ConnectorPartitionTraits;
import com.starrocks.connector.PartitionUtil;
import com.starrocks.connector.statistics.StatisticsUtils;
import com.starrocks.qe.AuditInternalLog;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.QueryState;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.sql.ast.ColumnDef;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.type.Type;
import org.apache.commons.lang.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.zip.CRC32;

public class ExternalSampleStatisticsCollectJob extends ExternalFullStatisticsCollectJob {
    private static final Logger LOG = LogManager.getLogger(ExternalSampleStatisticsCollectJob.class);

    public ExternalSampleStatisticsCollectJob(String catalogName, Database db, Table table, List<String> partitionNames,
                                              List<String> columnNames, List<Type> columnTypes,
                                              StatsConstants.AnalyzeType type, StatsConstants.ScheduleType scheduleType,
                                              Map<String, String> properties, List<String> allPartitionNames) {
        super(catalogName, db, table, partitionNames, columnNames, columnTypes, type, scheduleType, properties);
        this.allPartitionNames = allPartitionNames;
    }

    public Set<Long> getSampledPartitionsHashValue() {
        return hashPartitionNames(partitionNames);
    }

    public int getAllPartitionSize() {
        return allPartitionNames.size();
    }

    // Hash set of every partition in the table (not just the sampled subset - contrast with
    // getSampledPartitionsHashValue). Used to give direct-value partition columns (see
    // StatisticUtils#isDirectValuePartitionColumn) an honest "sampled == all" partition record in
    // ColumnStatsMeta, so the standard SAMPLE row-count extrapolation formula
    // (rowCount / sampledPartitionSize * allPartitionSize) naturally comes out to a 1x no-op for them,
    // instead of needing a special read-time bypass.
    public Set<Long> getAllPartitionsHashValue() {
        return hashPartitionNames(allPartitionNames);
    }

    // Direct-value partition columns (see StatisticUtils#isDirectValuePartitionColumn) get their exact
    // NDV by scanning every partition instead of just the sampled subset - this is metadata-cheap (one
    // value per partition, partition-pruned) and the merged HLL that comes out of a full scan is already
    // exact, so it needs no sample extrapolation. All other columns keep the normal sampled-partition
    // behavior.
    //
    // The two groups are run as two independent phases, each force-flushed on its own: if the
    // direct-value phase finishes fully, its ColumnStatsMeta is committed (with full-coverage partition
    // counts) immediately, before the sampled-column phase even starts - so a later failure in that
    // second phase can't retroactively erase an already-successful full-partition scan (see PR #60703
    // review discussion). If the direct-value phase loses a query to a tolerated failure, it no longer
    // covers every partition, so the early full-coverage commit is skipped and those columns fall back to
    // the regular post-job commit, which records the partitions actually collected - they are extrapolated
    // like any sampled column instead of being trusted as complete.
    @Override
    protected void runCollectPhases(ConnectContext context, AnalyzeStatus analyzeStatus, long jobId) throws Exception {
        List<String> directValueColumnNames = new ArrayList<>();
        List<Type> directValueColumnTypes = new ArrayList<>();
        List<String> restColumnNames = new ArrayList<>();
        List<Type> restColumnTypes = new ArrayList<>();
        for (int i = 0; i < columnNames.size(); i++) {
            String columnName = columnNames.get(i);
            if (StatisticUtils.isDirectValuePartitionColumn(table, columnName)) {
                directValueColumnNames.add(columnName);
                directValueColumnTypes.add(columnTypes.get(i));
            } else {
                restColumnNames.add(columnName);
                restColumnTypes.add(columnTypes.get(i));
            }
        }

        int parallelism = Math.max(1, context.getSessionVariable().getStatisticCollectParallelism());
        resolveResumableCollectedPartitions();
        List<CollectTask> directValueTasks = buildDirectValueTasks(directValueColumnNames, directValueColumnTypes,
                parallelism, jobId);
        List<CollectTask> restTasks = buildCollectSQLListForColumns(partitionNames, restColumnNames, restColumnTypes,
                parallelism);
        long totalCollectSQL = directValueTasks.size() + restTasks.size();
        setTotalSQLNum(totalCollectSQL);

        long finishedSQLNum = 0;
        if (!directValueColumnNames.isEmpty()) {
            finishedSQLNum = executeCollectPhase(directValueTasks, context, analyzeStatus, finishedSQLNum,
                    totalCollectSQL, parallelism);
            flushInsertStatisticsData(context, true);
            // Only a phase that scanned every partition may claim full coverage. If a query was tolerated away,
            // these columns are no better covered than a sampled column and must be recorded as such - the
            // regular post-job commit does that from the actually-collected partitions.
            if (!hasToleratedFailures()) {
                commitDirectValueColumnsFully(directValueColumnNames);
            }
        }
        if (!restColumnNames.isEmpty()) {
            executeCollectPhase(restTasks, context, analyzeStatus, finishedSQLNum, totalCollectSQL, parallelism);
        }
        flushInsertStatisticsData(context, true);
        estimateStrata(context, analyzeStatus, restColumnNames, restColumnTypes, jobId);
        cleanupStaleRawKeyedRows(context, jobId);
        cleanupDroppedPartitionStats(context, jobId);
        reportToleratedFailures(analyzeStatus, jobId);
    }

    // Partitions and VALUES text per metadata query: the query reads only its own VALUES list, so these bound
    // the statement size (long string partition values make a row longer), not any scan.
    @VisibleForTesting
    static final int METADATA_PARTITIONS_PER_QUERY = 2000;
    private static final int METADATA_BYTES_PER_QUERY = 1 << 20;

    // Queries for the direct-value columns over every partition. On a large table whose connector knows the exact
    // partition row counts (ExternalStatsCollectTraits#exactPartitionRowCounts), each partition's row is built from
    // the connector's partition metadata instead of a scan: an identity partition column holds exactly the partition
    // value in every row of the partition, so its row count, null count, distinct count and min / max follow from the
    // value and the partition's live row count. Scanning every partition for that is what kept a sampled ANALYZE of a
    // table with many partitions from ever finishing: the cost grew with the partitions and files, not with the
    // sample.
    //
    // The rows still go through a query - over a constant VALUES list, reading nothing - so the backend
    // computes the sketch and bounds with the same functions as a scan: rows written this way and by a scan
    // merge into the same distinct count. A partition the metadata cannot answer for (no live row count, e.g.
    // under equality deletes, or a value that does not parse) and a column of a type not handled here keep
    // the scan.
    @VisibleForTesting
    List<CollectTask> buildDirectValueTasks(List<String> columns, List<Type> types, int parallelism, long jobId) {
        if (columns.isEmpty() || allPartitionNames.size() <= Config.statistic_sample_collect_partition_size) {
            return buildCollectSQLListForColumns(allPartitionNames, columns, types, parallelism);
        }
        Map<String, Long> rowCounts;
        try {
            rowCounts = collectTraits.exactPartitionRowCounts(allPartitionNames);
        } catch (Exception e) {
            LOG.warn("[ExternalStats] failed to read partition row counts, scanning direct-value columns | " +
                    "jobId={} table={}", jobId, table.getName(), e);
            rowCounts = Collections.emptyMap();
        }
        if (rowCounts == null) {
            return buildCollectSQLListForColumns(allPartitionNames, columns, types, parallelism);
        }
        List<String> valueColumns = collectTraits.partitionValueColumns();
        Collection<String> nullValues = table.partitionNullValues();
        List<CollectTask> tasks = new ArrayList<>();
        List<String> scanColumns = new ArrayList<>();
        List<Type> scanTypes = new ArrayList<>();
        // Partitions that some metadata column could not be answered for, scanned for those columns.
        Map<String, List<String>> fallbackByColumn = new LinkedHashMap<>();
        int metadataPartitions = 0;
        for (int c = 0; c < columns.size(); c++) {
            String column = columns.get(c);
            Type type = types.get(c);
            int valueIndex = partitionValueIndex(valueColumns, column);
            if (valueIndex < 0 || !supportsMetadataValue(type) || rowCounts.isEmpty()) {
                scanColumns.add(column);
                scanTypes.add(type);
                continue;
            }
            List<String> rows = new ArrayList<>();
            List<String> chunk = new ArrayList<>();
            List<String> fallback = new ArrayList<>();
            long chunkBytes = 0;
            for (String partition : allPartitionNames) {
                if (DO_NOT_COLLECT_PARTITIONS.contains(partition)) {
                    continue;
                }
                String row = metadataValuesRow(partition, rowCounts.get(partition), valueIndex, valueColumns.size(),
                        nullValues, type);
                if (row == null) {
                    fallback.add(partition);
                    continue;
                }
                rows.add(row);
                chunk.add(partition);
                chunkBytes += row.length();
                if (chunk.size() >= METADATA_PARTITIONS_PER_QUERY || chunkBytes >= METADATA_BYTES_PER_QUERY) {
                    tasks.add(metadataTask(chunk, column, type, rows));
                    rows = new ArrayList<>();
                    chunk = new ArrayList<>();
                    chunkBytes = 0;
                }
            }
            if (!chunk.isEmpty()) {
                tasks.add(metadataTask(chunk, column, type, rows));
            }
            metadataPartitions = Math.max(metadataPartitions, allPartitionNames.size() - fallback.size());
            if (!fallback.isEmpty()) {
                fallbackByColumn.put(column, fallback);
            }
        }
        int metadataTasks = tasks.size();
        tasks.addAll(buildCollectSQLListForColumns(allPartitionNames, scanColumns, scanTypes, parallelism));
        for (Map.Entry<String, List<String>> entry : fallbackByColumn.entrySet()) {
            tasks.addAll(buildCollectSQLListForColumns(entry.getValue(), List.of(entry.getKey()),
                    List.of(types.get(columns.indexOf(entry.getKey()))), parallelism));
        }
        LOG.info("[ExternalStats] direct-value columns from partition metadata | jobId={} catalog={} db={} " +
                        "table={} partitions={} metadataPartitions={} metadataQueries={} scannedColumns={} " +
                        "fallbackPartitions={}", jobId, getCatalogName(), db.getOriginName(), table.getName(),
                allPartitionNames.size(), metadataPartitions, metadataTasks, scanColumns,
                fallbackByColumn.entrySet().stream().collect(Collectors.toMap(Map.Entry::getKey,
                        e -> e.getValue().size())));
        return tasks;
    }

    private CollectTask metadataTask(List<String> partitions, String column, Type type, List<String> valuesRows) {
        String sql = buildMetadataSQL(column, type, valuesRows);
        metadataInsertSqls.add(sql);
        return new CollectTask(partitions, List.of(column), sql);
    }

    // Index of the partition value that is the column's own value, or -1.
    private static int partitionValueIndex(List<String> valueColumns, String column) {
        for (int i = 0; i < valueColumns.size(); i++) {
            if (column.equalsIgnoreCase(valueColumns.get(i))) {
                return i;
            }
        }
        return -1;
    }

    // Types whose partition value text casts back to the very value a scan reads.
    @VisibleForTesting
    static boolean supportsMetadataValue(Type type) {
        return type.canStatistic() && !type.isCollectionType()
                && (type.isIntegerType() || type.getPrimitiveType().isCharFamily() || type.isDate());
    }

    // One row (partition name, value, live rows) of the metadata query's VALUES list, or null when the
    // partition's row count or value is not known.
    @VisibleForTesting
    static String metadataValuesRow(String partition, Long rowCount, int valueIndex, int valueCount,
                                    Collection<String> nullValues, Type type) {
        if (rowCount == null || rowCount <= 0) {
            return null;
        }
        List<String> values = PartitionUtil.toPartitionValues(partition);
        if (values.size() != valueCount) {
            return null;
        }
        String value = values.get(valueIndex);
        // Every supported type casts by its plain name; strings take no cast at all except for NULL.
        String castType = type.getPrimitiveType().isCharFamily() ? "VARCHAR" : type.getPrimitiveType().toString();
        String valueExpr;
        if (nullValues.contains(value)) {
            valueExpr = "cast(NULL as " + castType + ")";
        } else if (type.getPrimitiveType().isCharFamily()) {
            valueExpr = "'" + SqlUtils.escapeSqlString(value) + "'";
        } else if (type.isIntegerType()) {
            if (!value.matches("[-+]?\\d+")) {
                return null;
            }
            valueExpr = "cast(" + value + " as " + castType + ")";
        } else {
            valueExpr = "cast('" + SqlUtils.escapeSqlString(value) + "' as " + castType + ")";
        }
        // An Iceberg partition name is stored as it is (see partitionNameLiteral), hashed when it is long.
        return "('" + SqlUtils.escapeSqlString(StatisticUtils.toStoredPartitionName(partition)) + "', "
                + valueExpr + ", " + rowCount + ")";
    }

    // Writes the statistics rows of one direct-value column for the partitions in `valuesRows`, the same row a
    // scan would write: every row of a partition holds its value, so the value stands for the partition's rows.
    // The rows are computed and written by one INSERT ... SELECT, not fetched and sent back: a statement carrying
    // thousands of literal sketches is what a table of many partitions spends its time deploying.
    @VisibleForTesting
    String buildMetadataSQL(String column, Type type, List<String> valuesRows) {
        String dataSize = type.getPrimitiveType().isCharFamily()
                ? "rc * IFNULL(MAX(CHAR_LENGTH(v)), 0)" : "rc * " + type.getTypeSize();
        List<String> targetColumns = StatisticUtils.buildStatsColumnDef(
                StatsConstants.EXTERNAL_FULL_STATISTICS_TABLE_NAME).stream().map(ColumnDef::getName).toList();
        return "INSERT INTO " + StatsConstants.STATISTICS_DB_NAME + "."
                + StatsConstants.EXTERNAL_FULL_STATISTICS_TABLE_NAME + "(" + String.join(", ", targetColumns) + ") "
                + "SELECT '" + StatisticUtils.hashTableUuidForPkStorage(table.getUUID()) + "', p, '"
                + SqlUtils.escapeSqlString(StatisticUtils.toStoredExternalColumnName(column)) + "', '"
                + SqlUtils.escapeSqlString(getCatalogName())
                + "', '" + SqlUtils.escapeSqlString(db.getOriginName()) + "', '"
                + SqlUtils.escapeSqlString(table.getName()) + "', rc, " + dataSize + ", "
                + "IFNULL(hll_raw(v), hll_empty()), if(COUNT(v) = 0, rc, 0), "
                + getMinMaxFunction(type, "v", true) + ", " + getMinMaxFunction(type, "v", false) + ", now()"
                + " FROM (VALUES " + String.join(", ", valuesRows) + ") t(p, v, rc) GROUP BY p, rc";
    }

    // The metadata queries built for this job (see buildDirectValueTasks): they write their rows themselves.
    private final Set<String> metadataInsertSqls = new HashSet<>();

    @Override
    public void collectStatisticSync(String sql, ConnectContext context, AnalyzeStatus analyzeStatus)
            throws Exception {
        if (!metadataInsertSqls.contains(sql)) {
            super.collectStatisticSync(sql, context, analyzeStatus);
            return;
        }
        setDefaultSessionVariable(context);
        // The same retry the buffered statistics insert makes when the table has too many versions to load. Every
        // attempt runs within what is left of the job's deadline and the per-query cap, and a KILL or the deadline
        // ends the retries, including while waiting between attempts.
        for (int attempt = 0; ; attempt++) {
            checkCancelled(analyzeStatus);
            int remainingTimeoutS = calculateAndSetRemainingTimeout(context, analyzeStatus);
            if (Config.connector_table_analyze_query_timeout > 0) {
                int capped = (int) Math.min(remainingTimeoutS, Config.connector_table_analyze_query_timeout);
                context.getSessionVariable().setQueryTimeoutS(capped);
                context.getSessionVariable().setInsertTimeoutS(capped);
            }
            Stopwatch watch = Stopwatch.createStarted();
            StatementBase insert = SqlParser.parse(sql, context.getSessionVariable()).get(0);
            StmtExecutor executor = StmtExecutor.newInternalExecutor(context, insert);
            context.setExecutor(executor);
            context.setQueryId(UUIDUtil.genUUID());
            context.setStartTime();
            executor.execute();
            if (context.getState().getStateType() != QueryState.MysqlStateType.ERR) {
                // Recorded like the collection query it replaces (see StatisticExecutor#executeDQL), as a DML.
                AuditInternalLog.handleInternalLog(AuditInternalLog.InternalType.DML,
                        DebugUtil.printId(context.getQueryId()), sql, watch);
                return;
            }
            String errorMessage = context.getState().getErrorMessage();
            LOG.warn("[ExternalStats] statistics insert failed | jobId={} queryId={} attempt={} error={}",
                    analyzeStatus.getId(), DebugUtil.printId(context.getQueryId()), attempt + 1, errorMessage);
            if (attempt >= MAX_INSERT_RETRIES || !StringUtils.contains(errorMessage, TOO_MANY_VERSIONS_MARKER)) {
                throw new DdlException(errorMessage);
            }
            long deadline = System.currentTimeMillis() + Math.min(Config.statistic_collect_too_many_version_sleep,
                    remainingTimeoutS * 1000L);
            while (System.currentTimeMillis() < deadline) {
                checkCancelled(analyzeStatus);
                Thread.sleep(Math.min(1000L, Math.max(1L, deadline - System.currentTimeMillis())));
            }
        }
    }

    private static final int MAX_INSERT_RETRIES = 5;

    // Size of every partition of the table, from the connector's metadata: rows when it knows them for every
    // partition, else data bytes; null when it knows neither, and then the sample is not stratified.
    public record PartitionSizes(Map<String, Long> sizes, boolean rows) {
    }

    private List<String> outlierPartitions = Collections.emptyList();
    private PartitionSizes partitionSizes;

    // `outliers` are part of the sampled partitions and form their own stratum (see
    // StatisticUtils#pickOutlierPartitions); `sizes` lets the collection estimate whole-table values by stratum.
    public void setStrata(List<String> outliers, PartitionSizes sizes) {
        this.outlierPartitions = outliers;
        this.partitionSizes = sizes;
    }

    // Set when this job is one of several query-triggered collections that add up (see ExternalSampleBatchPlanner).
    private ExternalSampleBatch batch;

    public void setBatch(ExternalSampleBatch batch) {
        this.batch = batch;
        setStrata(batch.getOutliers(), batch.getSizes());
    }

    public ExternalSampleBatch getBatch() {
        return batch;
    }

    // A batch names exactly the partitions to read: what is already collected was left out when it was planned.
    @Override
    protected void resolveResumableCollectedPartitions() {
        if (batch == null) {
            super.resolveResumableCollectedPartitions();
        }
    }

    public List<String> getOutlierPartitions() {
        return outlierPartitions;
    }

    private static boolean hasDeletes(long[] scanSize, long liveRows) {
        return scanSize != null && scanSize.length > 2 && scanSize[2] >= 0 && scanSize[2] != liveRows;
    }

    public static PartitionSizes resolvePartitionSizes(Table table, List<String> partitionNames) {
        try {
            ConnectorPartitionTraits traits = ConnectorPartitionTraits.build(table);
            Map<String, Long> rows = traits.getPartitionRowCounts(partitionNames);
            Map<String, long[]> scanSizes = traits.getPartitionScanSizes(partitionNames);
            // Rows net of deletes are only a lower bound (a delete may match no row), so they are taken as the
            // stratum sizes only when no partition reports deletes: its pre-delete rows equal its live rows.
            if (!rows.isEmpty() && rows.keySet().containsAll(partitionNames)
                    && rows.entrySet().stream().noneMatch(e -> hasDeletes(scanSizes.get(e.getKey()), e.getValue()))) {
                return new PartitionSizes(rows, true);
            }
            if (scanSizes.keySet().containsAll(partitionNames)) {
                Map<String, Long> bytes = Maps.newHashMap();
                scanSizes.forEach((name, size) -> bytes.put(name, size[1]));
                return new PartitionSizes(bytes, false);
            }
        } catch (Exception e) {
            LOG.warn("[ExternalStats] failed to get partition sizes, not stratifying the sample | table={}",
                    table.getName(), e);
        }
        return null;
    }

    // Whole-table row count, null count and distinct count per sampled column, estimated by stratum from the
    // rows this run wrote, and recorded with the column so the read path uses them in place of scaling the
    // sampled partitions' average up to the table (see StatisticsUtils#estimateColumnStatistics):
    //  - rows: the metadata totals when they are rows, else the regular stratum's rows per byte times the
    //    regular bytes, plus what the outliers hold;
    //  - nulls: the regular stratum's null ratio over its rows, plus the outliers' own nulls;
    //  - distinct values: the read path's extrapolation over the regular stratum only - an outlier is not one
    //    of many alike partitions and throws the model off - and never below what the whole sample saw.
    // Best-effort: on any failure the columns keep the old extrapolation.
    @VisibleForTesting
    void estimateStrata(ConnectContext context, AnalyzeStatus analyzeStatus, List<String> columns,
                                List<Type> types, long jobId) throws DdlException {
        if (partitionSizes == null || columns.isEmpty()) {
            return;
        }
        List<String> statable = new ArrayList<>();
        for (int i = 0; i < columns.size(); i++) {
            if (types.get(i).canStatistic() && !types.get(i).isCollectionType()) {
                statable.add(columns.get(i));
            }
        }
        if (statable.isEmpty()) {
            return;
        }
        // Sized by bytes, an outlier counts with the rows its read stored. Without its total row count a capped
        // read of it stays unscaled and would undercount the stratum, so the estimate is not used then.
        if (!partitionSizes.rows() && outlierPartitions.stream().anyMatch(this::mayTruncateUnscaled)) {
            LOG.info("[ExternalStats] stratified sample estimate skipped, an outlier may be read unscaled | " +
                    "jobId={} table={}", jobId, table.getName());
            return;
        }
        // A batch estimates from every collected partition, by leaving out the names that are none of the table's.
        if (batch != null && batch.getInvalidStoredNames().size() > ExternalSampleBatch.NAMES_PER_QUERY) {
            LOG.info("[ExternalStats] stratified sample estimate skipped, too many stale partition names | " +
                    "jobId={} table={} names={}", jobId, table.getName(), batch.getInvalidStoredNames().size());
            return;
        }
        List<String> sampled = batch == null ? partitionNames : batch.coveredPartitions();
        int tablePartitions = batch == null ? allPartitionNames.size() : batch.getCollectableCount();
        // Cancellation and the job deadline propagate; only the estimate itself is best effort.
        checkCancelled(analyzeStatus);
        calculateAndSetRemainingTimeout(context, analyzeStatus);
        try {
            List<JsonArray> rows = executeRepoDQL(context, buildStrataSQL(statable));
            Map<String, String> storedToReal = StatisticUtils.externalStoredToRealColumnNames(statable);
            long sampledChecksum = batch == null ? 0 : partitionChecksum(table, sampled);
            Map<String, double[]> rowEstimates = new HashMap<>();
            Map<String, Double> ndvEstimates = new HashMap<>(sampleNdvEstimates);
            for (JsonArray row : rows) {
                String column = storedToReal.getOrDefault(row.get(0).getAsString(), row.get(0).getAsString());
                // The strata need what was planned for them: every outlier (they are subtracted from the
                // metadata totals) and, when sized by bytes, every sampled partition (their bytes scale the
                // rows read). A tolerated failure that lost one leaves the column on the old extrapolation.
                if (!coversStrata(column, row, sampled.size(), sampledChecksum)) {
                    continue;
                }
                double[] estimate = estimateFromStrataRow(row, partitionSizes, sampled, outlierPartitions,
                        tablePartitions);
                if (estimate != null) {
                    rowEstimates.put(column, new double[] {estimate[0], estimate[1]});
                    ndvEstimates.put(column, estimate[2]);
                }
            }
            sampleRowEstimates = rowEstimates;
            sampleNdvEstimates = ndvEstimates;
            LOG.info("[ExternalStats] stratified sample estimate | jobId={} catalog={} db={} table={} outliers={} " +
                            "sizeByRows={} columns={}", jobId, getCatalogName(), db.getOriginName(), table.getName(),
                    outlierPartitions, partitionSizes.rows(), rowEstimates.size());
        } catch (Exception e) {
            LOG.warn("[ExternalStats] stratified sample estimate failed, keeping the old extrapolation | jobId={} " +
                    "table={}", jobId, table.getName(), e);
        }
    }

    private boolean coversStrata(String column, JsonArray row, int sampledCount, long sampledChecksum) {
        if (batch == null) {
            return collectedPartitionsByColumn.getOrDefault(column, Collections.emptySet())
                    .containsAll(partitionSizes.rows() ? outlierPartitions : partitionNames);
        }
        // Rows of earlier batches count too, so this is told from the rows themselves. Columns may have been collected
        // over different partitions, as many as they are, and the sampled bytes are those of one set.
        int outliers = row.get(13).getAsInt();
        return outliers == outlierPartitions.size()
                && (partitionSizes.rows() || (row.get(3).getAsInt() + outliers == sampledCount
                && row.get(14).getAsLong() == sampledChecksum));
    }

    // The same as sum(crc32(partition_name)) over the rows of `partitions`.
    @VisibleForTesting
    static long partitionChecksum(Table table, List<String> partitions) {
        long sum = 0;
        for (String partition : partitions) {
            CRC32 crc = new CRC32();
            crc.update(partitionNameKey(table, partition).getBytes(StandardCharsets.UTF_8));
            sum += crc.getValue();
        }
        return sum;
    }

    private static final String SUBSET = "abs(cast(murmur_hash3_32(partition_name) as bigint)) % 3";

    // Per column: the regular stratum's rows, nulls, partitions, merged and per-partition distinct counts and the
    // nested-subset ones the read path's extrapolation takes; the outliers' rows and nulls; and the distinct count
    // over the whole sample. Only this run's partitions, latest row of each; for a batch, every collected partition of
    // the table, and also the number of outliers among them and a checksum of their names.
    @VisibleForTesting
    String buildStrataSQL(List<String> columns) {
        // The rows of this run's partitions, which it has just written under their keys (a NULL partition value
        // spelled out, a long name hashed). Unhashed rows from before the hashing are left out: this run has
        // written each of these partitions again.
        String partitionPredicate;
        if (batch == null) {
            partitionPredicate = " AND partition_name IN (" + partitionNames.stream()
                    .map(p -> "'" + SqlUtils.escapeSqlString(partitionNameKey(table, p)) + "'")
                    .collect(Collectors.joining(", ")) + ")";
        } else {
            partitionPredicate = batch.getInvalidStoredNames().isEmpty() ? ""
                    : " AND partition_name NOT IN (" + ExternalSampleBatch.quoted(batch.getInvalidStoredNames()) + ")";
        }
        String outlier = outlierPartitions.isEmpty() ? "false" : "partition_name IN (" + outlierPartitions.stream()
                .map(p -> "'" + SqlUtils.escapeSqlString(partitionNameKey(table, p)) + "'")
                .collect(Collectors.joining(", ")) + ")";
        String columnsIn = StatisticUtils.toStoredExternalColumnNames(columns).stream()
                .map(c -> "'" + SqlUtils.escapeSqlString(c) + "'").collect(Collectors.joining(", "));
        // The sketch fields are returned as cardinalities: estimateFromStrataRow parses them as numbers.
        return "SELECT column_name, sum(if(o, 0, row_count)), sum(if(o, 0, null_count)), sum(if(o, 0, 1)),"
                + " hll_cardinality(hll_union_agg(if(o, NULL, ndv))), sum(if(o, 0, hll_cardinality(ndv))),"
                + " hll_cardinality(hll_union_agg(if(NOT o AND s < 1, ndv, NULL))), sum(if(NOT o AND s < 1, 1, 0)),"
                + " hll_cardinality(hll_union_agg(if(NOT o AND s < 2, ndv, NULL))), sum(if(NOT o AND s < 2, 1, 0)),"
                + " sum(if(o, row_count, 0)), sum(if(o, null_count, 0)), hll_cardinality(hll_union_agg(ndv))"
                + (batch == null ? "" : ", sum(if(o, 1, 0)), sum(crc32(partition_name))")
                + " FROM (SELECT *, " + outlier + " AS o, " + SUBSET + " AS s, row_number() over ("
                + " partition by partition_name, column_name order by update_time desc) AS rn"
                + " FROM " + StatsConstants.EXTERNAL_FULL_STATISTICS_TABLE_NAME
                + " WHERE " + StatisticSQLBuilder.buildTableUUIDInPredicate(table.getUUID())
                + " AND column_name IN (" + columnsIn + ")" + partitionPredicate + ") t"
                + " WHERE rn = 1 GROUP BY column_name";
    }

    // {rows, nulls, distinct} from one row of buildStrataSQL, or null when the regular stratum is empty.
    @VisibleForTesting
    static double[] estimateFromStrataRow(JsonArray row, PartitionSizes sizes, List<String> sampled,
                                          List<String> outliers, int allPartitions) {
        double regRows = row.get(1).getAsDouble();
        double regNulls = row.get(2).getAsDouble();
        int regPartitions = row.get(3).getAsInt();
        if (regRows <= 0 || regPartitions <= 0) {
            return null;
        }
        double outRows = row.get(10).getAsDouble();
        double outNulls = row.get(11).getAsDouble();
        double allNdv = row.get(12).getAsDouble();
        Set<String> outlierSet = new HashSet<>(outliers);
        double total = 0;
        double outlierSize = 0;
        for (Map.Entry<String, Long> e : sizes.sizes().entrySet()) {
            total += e.getValue();
            if (outlierSet.contains(e.getKey())) {
                outlierSize += e.getValue();
            }
        }
        double regTotal;
        if (sizes.rows()) {
            regTotal = total - outlierSize;
        } else {
            double sampledBytes = 0;
            for (String partition : sampled) {
                if (!outlierSet.contains(partition)) {
                    sampledBytes += sizes.sizes().getOrDefault(partition, 0L);
                }
            }
            if (sampledBytes <= 0) {
                return null;
            }
            regTotal = regRows / sampledBytes * (total - outlierSize);
        }
        double rows = regTotal + outRows;
        double nulls = regNulls / regRows * regTotal + outNulls;
        int regularTotalPartitions = Math.max(regPartitions, allPartitions - outliers.size());
        double regNdv = StatisticsUtils.extrapolateSampledNdv(row.get(4).getAsDouble(), row.get(5).getAsDouble(),
                regPartitions, row.get(6).getAsDouble(), row.get(7).getAsLong(), row.get(8).getAsDouble(),
                row.get(9).getAsLong(), regularTotalPartitions);
        double ndv = Math.min(Math.max(regNdv, allNdv), Math.max(0, rows - nulls));
        return new double[] {rows, nulls, ndv};
    }

    // Best-effort early commit of ColumnStatsMeta for columns whose full-partition scan just succeeded
    // (see runCollectPhases): records their sampled-partition set as ALL partitions, so the standard
    // extrapolation formula naturally becomes a 1x no-op for them. Failure here is non-fatal - losing
    // just this early-commit optimization only costs a redundant full re-scan of every partition on the
    // next ANALYZE, not correctness (the existing metadata, whatever it says, is still handled correctly
    // by the normal SAMPLE/FULL logic in connector.statistics.StatisticsUtils#estimateColumnStatistics).
    private void commitDirectValueColumnsFully(List<String> directValueColumnNames) {
        try {
            new StatisticExecutor().commitExternalColumnStatsMeta(db, table, getCatalogName(), columnNames,
                    directValueColumnNames, StatsConstants.AnalyzeType.SAMPLE, getCreateTime(), properties,
                    Collections.emptySet(), getAllPartitionsHashValue(), getAllPartitionSize(), true);
        } catch (Exception e) {
            LOG.warn("Failed to eagerly commit ColumnStatsMeta for direct-value partition columns {} on table {}",
                    directValueColumnNames, table.getName(), e);
        }
    }

    // A direct-value partition column is answered from the partition value itself, so its phase scans
    // every partition rather than the sampled subset (see runCollectPhases). Measuring its coverage
    // against the sample would call it complete while most of the table went uncollected.
    @Override
    public Map<String, Integer> getRequestedPartitionCountByColumn() {
        int sampled = getRequestedPartitionCount();
        int all = getAllPartitionSize();
        Map<String, Integer> result = Maps.newHashMap();
        for (String column : columnNames) {
            result.put(column, StatisticUtils.isDirectValuePartitionColumn(table, column) ? all : sampled);
        }
        return result;
    }

    @Override
    public String getName() {
        return "ExternalSample";
    }
}
