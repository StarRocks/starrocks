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
import com.google.common.collect.Maps;
import com.google.gson.JsonArray;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.Table;
import com.starrocks.common.DdlException;
import com.starrocks.common.util.SqlUtils;
import com.starrocks.connector.ConnectorPartitionTraits;
import com.starrocks.connector.statistics.StatisticsUtils;
import com.starrocks.qe.ConnectContext;
import com.starrocks.type.Type;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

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
        List<CollectTask> directValueTasks = buildCollectSQLListForColumns(allPartitionNames, directValueColumnNames,
                directValueColumnTypes, parallelism);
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
        // Cancellation and the job deadline propagate; only the estimate itself is best effort.
        checkCancelled(analyzeStatus);
        calculateAndSetRemainingTimeout(context, analyzeStatus);
        try {
            List<JsonArray> rows = executeRepoDQL(context, buildStrataSQL(statable));
            Map<String, double[]> rowEstimates = new HashMap<>();
            Map<String, Double> ndvEstimates = new HashMap<>(sampleNdvEstimates);
            for (JsonArray row : rows) {
                // The strata need what was planned for them: every outlier (they are subtracted from the
                // metadata totals) and, when sized by bytes, every sampled partition (their bytes scale the
                // rows read). A tolerated failure that lost one leaves the column on the old extrapolation.
                Set<String> collected = collectedPartitionsByColumn.getOrDefault(row.get(0).getAsString(),
                        Collections.emptySet());
                if (!collected.containsAll(partitionSizes.rows() ? outlierPartitions : partitionNames)) {
                    continue;
                }
                double[] estimate = estimateFromStrataRow(row, partitionSizes, partitionNames, outlierPartitions,
                        allPartitionNames.size());
                if (estimate != null) {
                    String column = row.get(0).getAsString();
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

    private static final String SUBSET = "abs(cast(murmur_hash3_32(partition_name) as bigint)) % 3";

    // Per column: the regular stratum's rows, nulls, partitions, merged and per-partition distinct counts and the
    // nested-subset ones the read path's extrapolation takes; the outliers' rows and nulls; and the distinct count
    // over the whole sample. Only this run's partitions, latest row of each.
    @VisibleForTesting
    String buildStrataSQL(List<String> columns) {
        String partitionsIn = partitionNames.stream().map(p -> "'" + SqlUtils.escapeSqlString(p) + "'")
                .collect(Collectors.joining(", "));
        String outlier = outlierPartitions.isEmpty() ? "false" : "partition_name IN (" + outlierPartitions.stream()
                .map(p -> "'" + SqlUtils.escapeSqlString(p) + "'").collect(Collectors.joining(", ")) + ")";
        String columnsIn = columns.stream().map(c -> "'" + SqlUtils.escapeSqlString(c) + "'")
                .collect(Collectors.joining(", "));
        // The sketch fields are returned as cardinalities: estimateFromStrataRow parses them as numbers.
        return "SELECT column_name, sum(if(o, 0, row_count)), sum(if(o, 0, null_count)), sum(if(o, 0, 1)),"
                + " hll_cardinality(hll_union_agg(if(o, NULL, ndv))), sum(if(o, 0, hll_cardinality(ndv))),"
                + " hll_cardinality(hll_union_agg(if(NOT o AND s < 1, ndv, NULL))), sum(if(NOT o AND s < 1, 1, 0)),"
                + " hll_cardinality(hll_union_agg(if(NOT o AND s < 2, ndv, NULL))), sum(if(NOT o AND s < 2, 1, 0)),"
                + " sum(if(o, row_count, 0)), sum(if(o, null_count, 0)), hll_cardinality(hll_union_agg(ndv))"
                + " FROM (SELECT *, " + outlier + " AS o, " + SUBSET + " AS s, row_number() over ("
                + " partition by partition_name, column_name order by update_time desc) AS rn"
                + " FROM " + StatsConstants.EXTERNAL_FULL_STATISTICS_TABLE_NAME
                + " WHERE " + StatisticSQLBuilder.buildTableUUIDInPredicate(table.getUUID())
                + " AND column_name IN (" + columnsIn + ") AND partition_name IN (" + partitionsIn + ")) t"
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
                    directValueColumnNames, StatsConstants.AnalyzeType.SAMPLE, LocalDateTime.now(), properties,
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
