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

import com.starrocks.catalog.Database;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.type.Type;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.List;
import java.util.Map;

public class ExternalHistogramStatisticsCollectJob extends StatisticsCollectJob {
    private static final Logger LOG = LogManager.getLogger(ExternalHistogramStatisticsCollectJob.class);

    private final String catalogName;

    // Columns whose histogram row actually reached storage. Null until collect() has run; a job that
    // tolerated a failed column collected fewer columns than it declared, and only these may be recorded
    // as having a histogram (see StatisticExecutor#collectStatistics).
    private List<String> collectedColumns = null;

    public ExternalHistogramStatisticsCollectJob(String catalogName, Database db, Table table, List<String> columnNames,
                                                 List<Type> columnTypes, StatsConstants.AnalyzeType type,
                                                 StatsConstants.ScheduleType scheduleType,
                                                 Map<String, String> properties) {
        super(db, table, columnNames, columnTypes, type, scheduleType, properties);
        this.catalogName = catalogName;
    }

    @Override
    public String getCatalogName() {
        return catalogName;
    }

    @Override
    public String getName() {
        return "ExternalHistogram";
    }

    // A uniform file pick under a scan cap misses a value living in a few big files among many small ones; on Iceberg
    // the scan can pick a size-aware weighted sample instead (IcebergMetadata#pickWeightedSampleTasks), and the
    // queries weight each row by IcebergTable.SAMPLE_WEIGHT. The weighted pick needs a files cap; without one the scan
    // takes the uniform pick, so the queries stay unweighted too.
    boolean isWeightedSample() {
        return table.supportsWeightedStatisticsSample()
                && !"false".equalsIgnoreCase(
                        properties == null ? null : properties.get(StatsConstants.EXTERNAL_HISTOGRAM_WEIGHTED_SAMPLE))
                && ExternalFullStatisticsCollectJob.resolveScanCap(properties,
                        StatsConstants.EXTERNAL_ANALYZE_SCAN_FILES_CAP, Config.connector_table_analyze_scan_files_cap,
                        -1) > 0;
    }

    @Override
    public void collect(ConnectContext context, AnalyzeStatus analyzeStatus) throws Exception {
        SessionVariable sessionVariable = context.getSessionVariable();
        sessionVariable.setNewPlanerAggStage(1);

        // The MCV query reads the whole table and the histogram query reads every file to sample from it. Bound
        // both with the scan caps column statistics collection uses (PROPERTIES over the global Config), read back
        // by the scan node of a statistics connection. Under a cap the stored counts are those of the rows read:
        // the read side uses only their shares, scaled to the row count of the statistics that hold the histogram.
        long savedScanBytesCap = sessionVariable.getExternalStatsScanBytesCap();
        long savedScanFilesCap = sessionVariable.getExternalStatsScanFilesCap();
        long savedScanRowsCap = sessionVariable.getExternalStatsScanRowsCap();
        boolean savedScanWeighted = sessionVariable.isExternalStatsScanWeighted();
        boolean weighted = isWeightedSample();
        long jobId = analyzeStatus.getId();
        long scanBytesCap = ExternalFullStatisticsCollectJob.resolveScanCap(properties,
                StatsConstants.EXTERNAL_ANALYZE_SCAN_BYTES_CAP, Config.connector_table_analyze_scan_bytes_cap, jobId);
        long scanFilesCap = ExternalFullStatisticsCollectJob.resolveScanCap(properties,
                StatsConstants.EXTERNAL_ANALYZE_SCAN_FILES_CAP, Config.connector_table_analyze_scan_files_cap, jobId);
        long scanRowsCap = ExternalFullStatisticsCollectJob.resolveScanCap(properties,
                StatsConstants.EXTERNAL_ANALYZE_SCAN_ROWS_CAP, Config.connector_table_analyze_scan_rows_cap, jobId);
        LOG.info("[ExternalStats] histogram scan budget | jobId={} catalog={} db={} table={} bytesCap={} filesCap={} " +
                        "rowsCap={} weighted={}", jobId, catalogName, db.getOriginName(), table.getName(), scanBytesCap,
                scanFilesCap, scanRowsCap, weighted);

        HistogramCollector collector =
                new HistogramCollector(new ExternalHistogramTraits(this, new HistogramCollectParams(properties)));
        try {
            sessionVariable.setExternalStatsScanBytesCap(scanBytesCap);
            sessionVariable.setExternalStatsScanFilesCap(scanFilesCap);
            sessionVariable.setExternalStatsScanRowsCap(scanRowsCap);
            sessionVariable.setExternalStatsScanWeighted(weighted);
            collector.collect(context, analyzeStatus);
        } finally {
            sessionVariable.setExternalStatsScanBytesCap(savedScanBytesCap);
            sessionVariable.setExternalStatsScanFilesCap(savedScanFilesCap);
            sessionVariable.setExternalStatsScanRowsCap(savedScanRowsCap);
            sessionVariable.setExternalStatsScanWeighted(savedScanWeighted);
            collectedColumns = List.copyOf(collector.collectedColumns());
        }
    }

    /**
     * The columns this job actually produced a histogram for, which is every declared column unless a
     * column's collection failed and was tolerated (see {@link HistogramCollectTraits#toleratesColumnFailure}).
     * Recording a histogram for a column that has none would leave metadata pointing at nothing.
     */
    public List<String> getCollectedColumns() {
        return collectedColumns == null ? columnNames : collectedColumns;
    }
}
