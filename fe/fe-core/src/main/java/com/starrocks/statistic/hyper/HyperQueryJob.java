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

package com.starrocks.statistic.hyper;

import com.google.common.collect.Lists;
import com.starrocks.analysis.Expr;
import com.starrocks.analysis.FunctionCallExpr;
import com.starrocks.analysis.IntLiteral;
import com.starrocks.analysis.StringLiteral;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.ScalarType;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.Type;
import com.starrocks.common.util.SqlUtils;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.statistic.StatisticExecutor;
import com.starrocks.statistic.StatisticUtils;
import com.starrocks.statistic.StatsConstants;
import com.starrocks.statistic.base.BaseColumnStats;
import com.starrocks.statistic.base.ColumnClassifier;
import com.starrocks.statistic.base.ColumnStats;
import com.starrocks.statistic.base.DefaultColumnStats;
import com.starrocks.statistic.base.MultiColumnStats;
import com.starrocks.statistic.base.PartitionSampler;
import com.starrocks.statistic.sample.TabletSampleManager;
import com.starrocks.thrift.TStatisticData;
import org.apache.commons.lang.StringEscapeUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static com.starrocks.sql.optimizer.statistics.ColumnStatistic.DEFAULT_COLLECTION_SIZE;

public abstract class HyperQueryJob {
    private static final Logger LOG = LogManager.getLogger(HyperQueryJob.class);

    protected final ConnectContext context;
    protected final long analyzeId;
    protected final Database db;
    protected final Table table;
    protected final List<ColumnStats> columnStats;
    protected final List<Long> partitionIdList;

    // pipeline dop
    protected int pipelineDop;
    // result buffer
    protected List<String> sqlBuffer = Lists.newArrayList();
    protected List<List<Expr>> rowsBuffer = Lists.newArrayList();

    protected int failures = 0;
    protected int totals = 0;
    protected Throwable lastFailure;

    protected HyperQueryJob(ConnectContext context, long analyzeId, Database db, Table table, List<ColumnStats> columnStats,
                            List<Long> partitionIdList) {
        this.context = context;
        this.analyzeId = analyzeId;
        this.db = db;
        this.table = table;
        this.columnStats = columnStats;
        this.partitionIdList = partitionIdList;
        this.pipelineDop = context.getSessionVariable().getStatisticCollectParallelism();
    }

    protected void checkCancelled() {
        if (GlobalStateMgr.getCurrentState().getAnalyzeMgr().isAnalyzeCancelled(analyzeId)) {
            throw new RuntimeException("USER_CANCEL: kill analyze");
        }
    }

    public void queryStatistics() {
        String tableName = StringEscapeUtils.escapeSql(db.getOriginName() + "." + table.getName());
        List<String> sqlList = buildQuerySQL();
        for (String sql : sqlList) {
            checkCancelled();
            // execute sql
            List<TStatisticData> dataList = executeStatisticsQuery(sql, context);

            for (TStatisticData data : dataList) {
                checkCancelled();
                Partition partition = table.getPartition(data.getPartitionId());
                if (partition == null) {
                    continue;
                }
                String partitionName = StringEscapeUtils.escapeSql(partition.getName());
                sqlBuffer.add(createInsertValueSQL(data, tableName, partitionName));
                rowsBuffer.add(createInsertValueExpr(data, tableName, partitionName));
            }
        }
    }

    protected List<String> buildQuerySQL() {
        return Collections.emptyList();
    }

    /**
     * Returns true if {@code stats} is a VARCHAR/CHAR column whose declared length exceeds
     * {@code threshold}; during statistics collection, such wide columns are isolated into
     * one SQL per column.
     */
    protected static boolean isWideStringColumn(ColumnStats stats, long threshold) {
        if (!(stats instanceof BaseColumnStats)) {
            return false;
        }
        Type type = ((BaseColumnStats) stats).getColumnType();
        if (!(type instanceof ScalarType) || !type.getPrimitiveType().isCharFamily()) {
            return false;
        }
        return ((ScalarType) type).getLength() > threshold;
    }

    public List<List<Expr>> getStatisticsData() {
        List<List<Expr>> r = rowsBuffer;
        rowsBuffer = Lists.newArrayList();
        return r;
    }

    public List<String> getStatisticsValueSQL() {
        List<String> s = sqlBuffer;
        sqlBuffer = Lists.newArrayList();
        return s;
    }

    public int getFailures() {
        return failures;
    }

    public int getTotals() {
        return totals;
    }

    public Throwable getLastFailure() {
        return lastFailure;
    }

    protected List<TStatisticData> executeStatisticsQuery(String sql, ConnectContext context) {
        try {
            checkCancelled();
            totals++;
            LOG.debug("statistics collect sql : " + sql);
            StatisticExecutor executor = new StatisticExecutor();
            // set default session variables for stats context
            setDefaultSessionVariable(context);
            return executor.executeStatisticDQL(context, sql);
        } catch (Exception e) {
            if (e.getMessage().contains("USER_CANCEL")) {
                lastFailure = e;
                throw e;
            }
            failures++;
            String message = "execute statistics query failed, sql: " + sql +  ", error: " + e.getMessage();
            LOG.error(message, e);
            lastFailure = new RuntimeException(message, e);
            return Collections.emptyList();
        } finally {
            context.setStartTime();
        }
    }

    protected String createInsertValueSQL(TStatisticData data, String tableName, String partitionName) {
        List<String> params = Lists.newArrayList();

        params.add(String.valueOf(table.getId()));
        params.add(String.valueOf(data.getPartitionId()));
        params.add("'" + SqlUtils.escapeSqlString(StatisticUtils.toStoredColumnName(data.getColumnName())) + "'");
        params.add(String.valueOf(db.getId()));
        params.add("'" + tableName + "'");
        params.add("'" + partitionName + "'");
        params.add(String.valueOf(data.getRowCount()));
        params.add(String.valueOf(data.getDataSize()));
        params.add("hll_deserialize(unhex('mockData'))");
        params.add(String.valueOf(data.getNullCount()));
        params.add("'" + data.getMax() + "'");
        params.add("'" + data.getMin() + "'");
        params.add("now()");
        params.add(String.valueOf(data.getCollectionSize() <= 0 ? DEFAULT_COLLECTION_SIZE : data.getCollectionSize()));
        return "(" + String.join(", ", params) + ")";
    }

    protected List<Expr> createInsertValueExpr(TStatisticData data, String tableName, String partitionName) {
        List<Expr> row = Lists.newArrayList();
        row.add(new IntLiteral(table.getId(), Type.BIGINT)); // table id, 8 byte
        row.add(new IntLiteral(data.getPartitionId(), Type.BIGINT)); // partition id, 8 byte
        row.add(new StringLiteral(StatisticUtils.toStoredColumnName(data.getColumnName()))); // column name, 20 byte
        row.add(new IntLiteral(db.getId(), Type.BIGINT)); // db id, 8 byte
