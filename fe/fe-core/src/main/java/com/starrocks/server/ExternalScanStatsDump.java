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

package com.starrocks.server;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.Table;
import com.starrocks.connector.ConnectorMetadataRequestContext;
import com.starrocks.connector.PartitionInfo;
import com.starrocks.connector.iceberg.Partition;
import com.starrocks.connector.statistics.ConnectorTableColumnStats;
import com.starrocks.sql.analyzer.FeNameFormat;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Statistics;
import org.apache.iceberg.BaseTable;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * What a query dump records about the statistics of an external table scan, so that a replay can plan it without the
 * table's metadata. It lives apart from {@link MetadataMgr} so a dump change is not a change to the statistics entry
 * point; the Iceberg-specific parts (format version, partition transforms and per-partition counts) belong to the
 * dump, not to the metadata manager.
 */
class ExternalScanStatsDump {
    private static final Logger LOG = LogManager.getLogger(ExternalScanStatsDump.class);

    private final MetadataMgr metadataMgr;

    ExternalScanStatsDump(MetadataMgr metadataMgr) {
        this.metadataMgr = metadataMgr;
    }

    // An external table planned from ANALYZE statistics gets its scan row count from the max of the scanned columns'
    // own row counts, each SAMPLE-analyzed column extrapolated separately; no single table row count reproduces it,
    // so a query dump records them per column. They are read from the same (cached) statistics the plan just used.
    void captureAnalyzedColumnRowCounts(OptimizerContext session, String catalogName, Table table,
                                        Map<ColumnRefOperator, Column> columns) {
        if (session.getDumpInfo() == null || CatalogMgr.isInternalCatalog(catalogName)) {
            return;
        }
        List<ColumnRefOperator> refs = columns.keySet().stream()
                .filter(ref -> !FeNameFormat.FORBIDDEN_COLUMN_NAMES.contains(ref.getName()))
                .collect(Collectors.toList());
        List<String> columnNames = refs.stream().map(ref -> columns.get(ref).getName()).collect(Collectors.toList());
        List<ConnectorTableColumnStats> stats = GlobalStateMgr.getCurrentState().getStatisticStorage()
                .getConnectorTableStatistics(table, columnNames,
                        session.getOptimizerOptions().isQueryTriggerAnalyzeEnabled());
        for (int i = 0; i < refs.size() && i < stats.size(); i++) {
            if (!stats.get(i).isUnknown()) {
                session.getDumpInfo().addExternalColumnRowCount(table, refs.get(i).getName(),
                        (long) stats.get(i).getRowCount());
            }
        }
    }

    // Capture external-table statistics into the query dump at this single choke point -- it covers both the
    // connector branch and the internal/ANALYZE early-return, iceberg and hive alike -- so replay can feed them
    // back exactly as internal-table statistics are. Only fires while a dump is being taken.
    void captureTableStatistics(OptimizerContext session, String catalogName, Table table, Statistics statistics) {
        if (statistics == null || session == null || session.getDumpInfo() == null
                || CatalogMgr.isInternalCatalog(catalogName)) {
            return;
        }
        for (Map.Entry<ColumnRefOperator, ColumnStatistic> e : statistics.getColumnStatistics().entrySet()) {
            session.getDumpInfo().addTableStatistics(table, e.getKey().getName(), e.getValue());
        }
        // Also record the total row count. Iceberg has no hms scanRowCount to carry it, and replay needs it so
        // column NDVs/cardinality are not clamped by a tiny fallback row count. Zero is a valid finite count
        // (an empty external table) and must be recorded too, otherwise replay substitutes its nonzero fallback
        // (100 for iceberg / 1 for hive) and plans an empty table with the wrong cardinality.
        if (statistics.getOutputRowCount() >= 0 && !Double.isInfinite(statistics.getOutputRowCount())) {
            session.getDumpInfo().addExternalTableRowCount(table, (long) statistics.getOutputRowCount());
        }
        if (table instanceof IcebergTable icebergTable
                && icebergTable.getNativeTable() instanceof BaseTable) {
            session.getDumpInfo().addExternalTableFormatVersion(table, icebergTable.getFormatVersion());
        }
        // For a partitioned iceberg table also record its partition spec + names + per-partition counts (hive
        // captures the same via OptExternalPartitionPruner) so replay can reproduce partition pruning.
        if (table instanceof IcebergTable && !((IcebergTable) table).isUnPartitioned()) {
            captureIcebergPartitions(session, catalogName, (IcebergTable) table);
        }
    }

    // Record a partitioned iceberg table's partition spec, partition names, and real per-partition record
    // counts into the dump. Guarded so a metadata hiccup never fails the query being dumped.
    private void captureIcebergPartitions(OptimizerContext session, String catalogName, IcebergTable table) {
        try {
            List<String> transforms = table.getPartitionColumnNamesWithTransform();
            List<String> partitionNames = metadataMgr.listPartitionNames(catalogName, table.getCatalogDBName(),
                    table.getCatalogTableName(), ConnectorMetadataRequestContext.DEFAULT);
            session.getDumpInfo().addExternalTablePartitions(table, transforms, partitionNames);
            // Real per-partition record count (Iceberg $partitions.record_count, no data scan), reusing the
            // existing table_row_count section, so replay reconstructs each partition's DataFile with its true
            // row count instead of an even total/partitionCount split. getPartitions returns infos positionally
            // aligned to partitionNames.
            List<PartitionInfo> partitions = metadataMgr.getPartitions(catalogName, table, partitionNames);
            for (int i = 0; i < partitionNames.size() && i < partitions.size(); i++) {
                if (partitions.get(i) instanceof Partition) {
                    long recordCount = ((Partition) partitions.get(i)).getRecordCount();
                    if (recordCount > 0) {
                        session.getDumpInfo().addPartitionRowCount(table, partitionNames.get(i), recordCount);
                    }
                }
            }
        } catch (Exception e) {
            LOG.warn("failed to capture iceberg partitions for dump: {}.{}",
                    table.getCatalogDBName(), table.getCatalogTableName(), e);
        }
    }
}
