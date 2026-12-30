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
import com.starrocks.catalog.IcebergTable;
import com.starrocks.common.Config;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.thrift.TStatisticData;
import com.starrocks.type.Type;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.velocity.VelocityContext;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.starrocks.statistic.HistogramStatisticsUtils.buildBaseContext;
import static com.starrocks.statistic.HistogramStatisticsUtils.buildBucketsLiteral;
import static com.starrocks.statistic.HistogramStatisticsUtils.buildBucketsSql;
import static com.starrocks.statistic.HistogramStatisticsUtils.buildDefaultBucketSql;
import static com.starrocks.statistic.HistogramStatisticsUtils.quoteSqlString;
import static com.starrocks.statistic.StatsConstants.EXTERNAL_HISTOGRAM_STATISTICS_TABLE_NAME;

/**
 * Histogram collection for an external table: the rows are keyed by a hashed table UUID plus the
 * catalog/db/table names, and the write is followed by a best-effort cleanup of the raw-keyed rows
 * it superseded.
 *
 * @see HistogramCollector
 */
final class ExternalHistogramTraits extends HistogramCollectTraits {
    private static final Logger LOG = LogManager.getLogger(ExternalHistogramTraits.class);

    /**
     * The MCV and default-bucket queries carry no sample clause - unlike the histogram query - so their counts
     * are those of the rows scanned and are not scaled here. Under a scan cap (see
     * {@link ExternalHistogramStatisticsCollectJob#collect}) that is a part of the table: the read side uses only
     * the shares of the stored counts.
     */
    private static final double UNSAMPLED_RATIO = 1.0;

    private static final String MCV_STATISTIC_TEMPLATE =
            "select cast(version as INT), " +
                    "cast(column_key as varchar), cast(column_value as varchar) from (" +
                    "select " + StatsConstants.STATISTIC_EXTERNAL_HISTOGRAM_VERSION + " as version, " +
                    "$columnName as column_key, " +
                    "$countExpr as column_value " +
                    "from `$catalogName`.`$dbName`.`$tableName` where $columnName is not null " +
                    "group by $columnName ${having}" +
                    "order by $mcvOrder desc limit $topN ) t";

    // On a table whose statistics scans are capped the MCVs are nulled in the projection, not excluded in the scan
    // predicate: see HistogramStatisticsUtils#mcvNulledColumn. Other tables keep the predicate ($MCVExclude), which
    // prunes the partitions holding only MCVs.
    private static final String QUERY_HISTOGRAM_STATISTIC_TEMPLATE =
            "SELECT cast(" + StatsConstants.STATISTIC_EXTERNAL_HISTOGRAM_VERSION + " as INT)," +
                    " '$columnNameStr'," +
                    " histogram(`column_key`, cast($bucketNum as int), cast($sampleRatio as double))" +
                    " FROM (SELECT column_key FROM (SELECT $columnKey as column_key" +
                    " FROM `$catalogName`.`$dbName`.`$tableName`" +
                    " where $randCond and $columnName is not null$MCVExclude) s" +
                    " where column_key is not null" +
                    " ORDER BY column_key LIMIT $totalRows) t";

    private static final String QUERY_DEFAULT_BUCKET_STATISTIC_TEMPLATE =
            "SELECT cast(" + StatsConstants.STATISTIC_EXTERNAL_HISTOGRAM_VERSION + " as INT)," +
                    " '$columnNameStr', $bucketExpr" +
                    " FROM `$catalogName`.`$dbName`.`$tableName` where $columnName is not null";

    // Iceberg weighted sample (ExternalHistogramStatisticsCollectJob#isWeightedSample): a row counts its sample
    // weight, and the histogram's row sample keeps a row with probability sampleRatio * weight, so the MCV and the
    // bucket counts stay on the same scale. Values rank by the unrounded weighted count. A value whose weighted count
    // rounds to 0 is no MCV: it stays in the remainder at its true weight rather than being counted as 1. The stored
    // counts are integers, so such values lose their own share; with the default caps the weighted total runs to
    // thousands and they are far below an MCV's.
    private static final String WEIGHT_COLUMN = "`" + IcebergTable.SAMPLE_WEIGHT + "`";
    private static final String WEIGHTED_SUM = "sum(" + WEIGHT_COLUMN + ")";
    private static final String WEIGHTED_COUNT = "cast(round(" + WEIGHTED_SUM + ") as bigint)";
    private static final String WEIGHTED_HAVING = "having " + WEIGHTED_SUM + " >= 0.5 ";

    private final boolean weighted;

    ExternalHistogramTraits(StatisticsCollectJob job, HistogramCollectParams params) {
        super(job, params);
        this.weighted = job instanceof ExternalHistogramStatisticsCollectJob externalJob && externalJob.isWeightedSample();
    }

    @Override
    String statsTableName() {
        return EXTERNAL_HISTOGRAM_STATISTICS_TABLE_NAME;
    }

    @Override
    String statisticsDescription() {
        return "external histogram";
    }

    @Override
    boolean toleratesColumnFailure() {
        return true;
    }

    @Override
    boolean waitsOutSharedMemoryPressure() {
        return true;
    }

    @Override
    String buildMcvQuery(String columnName) {
        VelocityContext context = new VelocityContext();
        context.put("columnName", StatisticUtils.quoting(table, columnName));
        context.put("catalogName", catalogName);
        context.put("dbName", db.getOriginName());
        context.put("tableName", table.getName());
        context.put("topN", params.mcvSize());
        context.put("countExpr", weighted ? WEIGHTED_COUNT : "count(" + StatisticUtils.quoting(table, columnName) + ")");
        context.put("having", weighted ? WEIGHTED_HAVING : "");
        context.put("mcvOrder", weighted ? WEIGHTED_SUM : "column_value");

        return StatisticsCollectJob.build(context, MCV_STATISTIC_TEMPLATE);
    }

    @Override
    Map<String, String> buildMostCommonValues(List<TStatisticData> mcv) {
        return HistogramStatisticsUtils.buildMostCommonValues(mcv, UNSAMPLED_RATIO);
    }

    @Override
    String buildBucketsQuery(ConnectContext context, AnalyzeStatus analyzeStatus, String columnName,
                             Type columnType, Map<String, String> mostCommonValues) {
        // Skipping the buckets leaves one tail bucket holding all values - sum(MCVs).
        if (!StatisticsCollectJob.shouldSkipHistogramBuckets(columnType)) {
            return buildHistogramQuery(params.sampleRatio(), params.bucketNum(), mostCommonValues, columnName,
                    columnType);
        }
        if (!weighted) {
            return buildDefaultBucketSql(db, table, catalogName, columnName, mostCommonValues, UNSAMPLED_RATIO,
                    QUERY_DEFAULT_BUCKET_STATISTIC_TEMPLATE, "count(" + StatisticUtils.quoting(table, columnName) + ")");
        }
        // Weighted: sum the weight of the non-MCV rows directly and round once. The stored MCV counts are rounded
        // one by one, so the total minus them can lose the tail. coalesce: an empty sample sums to NULL.
        String quotedColumn = StatisticUtils.quoting(table, columnName);
        String tailWeight = mostCommonValues.isEmpty() ? WEIGHTED_SUM
                : "sum(if(" + quotedColumn + " in " + HistogramStatisticsUtils.mcvList(mostCommonValues, columnType)
                + ", 0, " + WEIGHT_COLUMN + "))";
        return buildDefaultBucketSql(db, table, catalogName, columnName, Map.of(), UNSAMPLED_RATIO,
                QUERY_DEFAULT_BUCKET_STATISTIC_TEMPLATE, "coalesce(round(" + tailWeight + "), 0)");
    }

    @Override
    void afterCollection(ConnectContext context, List<String> insertedColumns) {
        if (insertedColumns.isEmpty()) {
            return;
        }
        // Best-effort: remove the stale raw-keyed rows the fresh hashed-keyed rows just superseded.
        // The read side no longer depends on this for correctness (it dedups by update_time), so
        // this is purely storage hygiene - failures are logged, not fatal.
        try {
            StatisticExecutor statisticExecutor = new StatisticExecutor();
            if (!statisticExecutor.dropExternalHistogramRawColumns(context, table.getUUID(), insertedColumns)) {
                LOG.warn("[ExternalStats] failed to clean up stale raw-keyed histogram rows | catalog={} db={} " +
                                "table={} columns={}",
                        catalogName, db.getOriginName(), table.getName(), insertedColumns);
            }
        } catch (Exception e) {
            LOG.warn("[ExternalStats] failed to clean up stale raw-keyed histogram rows | catalog={} db={} table={} " +
                            "columns={}",
                    catalogName, db.getOriginName(), table.getName(), insertedColumns, e);
        }
    }

    @Override
    List<Expr> buildInsertRow(String columnName, String buckets, String mcvJson) {
        List<Expr> row = new ArrayList<>();
        row.add(new StringLiteral(StatisticUtils.hashTableUuidForPkStorage(table.getUUID())));
        row.add(new StringLiteral(columnName));
        row.add(new StringLiteral(catalogName));
        row.add(new StringLiteral(db.getOriginName()));
        row.add(new StringLiteral(table.getName()));
        row.add(buildBucketsLiteral(buckets));
        row.add(mcvJson == null ? new NullLiteral() : new StringLiteral(mcvJson));
        row.add(StatisticsCollectJob.nowFn());
        return row;
    }

    @Override
    String buildInsertRowSql(String columnName, String buckets, String mcvJson) {
        List<String> values = new ArrayList<>();
        values.add(quoteSqlString(StatisticUtils.hashTableUuidForPkStorage(table.getUUID())));
        values.add(quoteSqlString(columnName));
        values.add(quoteSqlString(catalogName));
        values.add(quoteSqlString(db.getOriginName()));
        values.add(quoteSqlString(table.getName()));
        values.add(buildBucketsSql(buckets));
        values.add(mcvJson == null ? "NULL" : quoteSqlString(mcvJson));
        values.add("NOW()");
        return "(" + String.join(", ", values) + ")";
    }

    @VisibleForTesting
    String buildHistogramQuery(double sampleRatio, Long bucketNum, Map<String, String> mostCommonValues,
                               String columnName, Type columnType) {
        VelocityContext context = buildBaseContext(db, table, catalogName, columnName);
        String quotedColumnName = StatisticUtils.quoting(table, columnName);
        // under a capped scan, "not in (MCVs)" pushed down would change which files the cap picks, so the bucket
        // query would not read the files the MCV query read
        if (table.capsStatisticsScans()) {
            context.put("columnKey", HistogramStatisticsUtils.mcvNulledColumn(mostCommonValues, quotedColumnName,
                    columnType));
            context.put("MCVExclude", "");
        } else {
            context.put("columnKey", quotedColumnName);
            HistogramStatisticsUtils.putMcvExclude(context, mostCommonValues, quotedColumnName, columnType);
        }

        context.put("bucketNum", bucketNum);
        context.put("sampleRatio", sampleRatio);
        // The scan evaluates a conjunct holding rand() per row even when its only slot is the per-range weight
        // (HiveDataSource::_decompose_conjunct_ctxs).
        context.put("randCond", "rand() <= " + HistogramStatisticsUtils.formatSampleRatio(sampleRatio)
                + (weighted ? " * " + WEIGHT_COLUMN : ""));
        context.put("totalRows", Config.histogram_max_sample_row_count);
        return StatisticsCollectJob.build(context, QUERY_HISTOGRAM_STATISTIC_TEMPLATE);
    }
}
