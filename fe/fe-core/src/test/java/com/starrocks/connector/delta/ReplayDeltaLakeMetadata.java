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

package com.starrocks.connector.delta;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.DeltaLakeTable;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.Table;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.metastore.MetastoreTable;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.credential.CloudConfigurationFactory;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Statistics;
import io.delta.kernel.internal.SnapshotImpl;
import io.delta.kernel.internal.actions.Format;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class ReplayDeltaLakeMetadata implements ConnectorMetadata {
    private final String catalogName;
    private final Map<String, Database> databases = new HashMap<>();
    private final Map<String, Map<String, ReplayTable>> tables = new HashMap<>();

    public ReplayDeltaLakeMetadata(String catalogName) {
        this.catalogName = catalogName;
    }

    public void registerTable(String dbName, String tableName, List<Column> columns, Long rowCount,
                              Map<String, ColumnStatistic> stats) {
        GlobalStateMgr state = GlobalStateMgr.getCurrentState();
        databases.computeIfAbsent(dbName, name -> {
            Database db = new Database(state.getNextId(), name);
            db.setCatalogName(catalogName);
            return db;
        });
        // The dump has no Delta log, but the scan planner still needs snapshot metadata.
        Metadata metadata = mock(Metadata.class);
        when(metadata.getId()).thenReturn(dbName + "." + tableName);
        when(metadata.getFormat()).thenReturn(new Format("parquet", Map.of()));
        SnapshotImpl snapshot = mock(SnapshotImpl.class);
        when(snapshot.getMetadata()).thenReturn(metadata);
        when(snapshot.getProtocol()).thenReturn(new Protocol(1, 2));
        MetastoreTable metastoreTable = new MetastoreTable(dbName, tableName, "file:///query_dump", 0);
        DeltaLakeTable table = new DeltaLakeTable(state.getNextId(), catalogName, dbName, tableName,
                columns, List.of(), snapshot, null, metastoreTable);
        tables.computeIfAbsent(dbName, ignored -> new HashMap<>())
                .put(tableName, new ReplayTable(table, rowCount, stats));
    }

    @Override
    public Table.TableType getTableType() {
        return Table.TableType.DELTALAKE;
    }

    @Override
    public CloudConfiguration getCloudConfiguration() {
        return CloudConfigurationFactory.buildCloudConfigurationForStorage(Map.of());
    }

    @Override
    public List<String> listDbNames(ConnectContext context) {
        return List.copyOf(databases.keySet());
    }

    @Override
    public Database getDb(ConnectContext context, String name) {
        return databases.get(name);
    }

    @Override
    public Table getTable(ConnectContext context, String dbName, String tableName) {
        ReplayTable replay = tables.getOrDefault(dbName, Map.of()).get(tableName);
        return replay == null ? null : replay.table();
    }

    @Override
    public Statistics getTableStatistics(OptimizerContext session, Table table, Map<ColumnRefOperator, Column> columns,
                                         List<PartitionKey> partitionKeys, ScalarOperator predicate, long limit,
                                         TvrVersionRange versionRange) {
        ReplayTable replay = tables.get(table.getCatalogDBName()).get(table.getCatalogTableName());
        Statistics.Builder stats = Statistics.builder()
                .setStatsSource(Statistics.StatsSource.TABLE_METADATA)
                .setOutputRowCount(replay.rowCount() == null ? 1 : replay.rowCount())
                .setTableRowCountMayInaccurate(replay.rowCount() == null);
        columns.forEach((ref, column) -> stats.addColumnStatistic(ref,
                replay.stats().getOrDefault(column.getName(), ColumnStatistic.unknown())));
        return stats.build();
    }

    private record ReplayTable(DeltaLakeTable table, Long rowCount, Map<String, ColumnStatistic> stats) {
    }
}
