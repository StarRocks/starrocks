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

package com.starrocks.connector.hive;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.HiveResource;
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.InternalCatalog;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.ResourceMgr;
import com.starrocks.catalog.Table;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.ConnectorMetadataRequestContext;
import com.starrocks.connector.ConnectorMgr;
import com.starrocks.connector.ConnectorTblMetaInfoMgr;
import com.starrocks.connector.GetRemoteFilesParams;
import com.starrocks.connector.RemoteFileInfo;
import com.starrocks.persist.AlterResourceInfo;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.CatalogMgr;
import com.starrocks.server.LocalMetastore;
import com.starrocks.server.MetadataMgr;
import com.starrocks.server.TemporaryTableMgr;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.dump.HiveMetaStoreTableDumpInfo;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.type.IntegerType;
import com.starrocks.type.StringType;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import static com.google.common.collect.ImmutableMap.toImmutableMap;

public class ReplayMetadataMgr extends MetadataMgr {
    private static final List<RemoteFileInfo> MOCKED_FILES = ImmutableList.of(
            new RemoteFileInfo(null, ImmutableList.of(), null));
    private Map<String, Map<String, Map<String, HiveTableInfo>>> replayTableMap;
    private long idGen = 0;
    // Metadata manager to fall back to for catalogs this legacy resource-mapping replay does not own -- set
    // to whatever manager was installed before (e.g. the MockedMetadataMgr the modern external-catalog replay
    // path installed), so a dump that mixes legacy resource-mapping hive tables with modern external-catalog
    // tables can still resolve the modern ones instead of NPE-ing here.
    private final MetadataMgr delegate;

    public ReplayMetadataMgr(LocalMetastore localMetastore,
                             ConnectorMgr connectorMgr,
                             ResourceMgr resourceMgr,
                             Map<String, Map<String, Map<String, HiveMetaStoreTableDumpInfo>>> externalTableInfoMap,
                             Map<String, Map<String, ColumnStatistic>> identifyToColumnStats,
                             MetadataMgr delegate) {
        super(localMetastore, new TemporaryTableMgr(), connectorMgr, new ConnectorTblMetaInfoMgr());
        this.delegate = delegate;
        init(resourceMgr, externalTableInfoMap, identifyToColumnStats);
    }

    private void init(ResourceMgr resourceMgr,
                      Map<String, Map<String, Map<String, HiveMetaStoreTableDumpInfo>>> externalTableInfoMap,
                      Map<String, Map<String, ColumnStatistic>> identifyToColumnStats) {
        replayTableMap = new HashMap<>();
        for (Map.Entry<String, Map<String, Map<String, HiveMetaStoreTableDumpInfo>>> resourceEntry :
                externalTableInfoMap.entrySet()) {
            String resourceName = resourceEntry.getKey();
            String catalogName;
            if (!resourceMgr.containsResource(resourceName)) {
                // we only support hive query dump now.
                HiveResource resource = new HiveResource(resourceName);
                try {
                    resource.alterProperties(new AlterResourceInfo(resourceName, "thrift://localhost:9083"));
                    resourceMgr.replayCreateResource(resource);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }

            catalogName = CatalogMgr.ResourceMappingCatalog.getResourceMappingCatalogName(resourceName, "hive");
            replayTableMap.putIfAbsent(catalogName, Maps.newHashMap());
            Map<String, Map<String, HiveTableInfo>> replayDbMap = replayTableMap.get(catalogName);
            Map<String, Map<String, HiveMetaStoreTableDumpInfo>> externalDbMap = resourceEntry.getValue();

            for (Map.Entry<String, Map<String, HiveMetaStoreTableDumpInfo>> dbEntry : externalDbMap.entrySet()) {
                String dbName = dbEntry.getKey();
                replayDbMap.putIfAbsent(dbName, Maps.newHashMap());
                Map<String, HiveTableInfo> replayTableMap = replayDbMap.get(dbName);

                Map<String, HiveMetaStoreTableDumpInfo> externalTableMap = dbEntry.getValue();
                for (Map.Entry<String, HiveMetaStoreTableDumpInfo> tableEntry : externalTableMap.entrySet()) {
                    String tableName = tableEntry.getKey();
                    HiveMetaStoreTableDumpInfo hiveMetaStoreTableDumpInfo = tableEntry.getValue();
                    List<String> dataColNames = hiveMetaStoreTableDumpInfo.getDataColumnNames();
                    List<String> partColNames = hiveMetaStoreTableDumpInfo.getPartColumnNames();
                    HiveTable.Builder tableBuilder = HiveTable.builder()
                            .setId(idGen++)
                            .setTableName(tableName)
                            .setCatalogName(catalogName)
                            .setResourceName(resourceName)
                            .setHiveDbName(dbName)
                            .setHiveTableName(tableName)
                            .setPartitionColumnNames(partColNames)
                            .setDataColumnNames(dataColNames)
                            .setFullSchema(mockColumns(partColNames, dataColNames))
                            .setTableLocation("")
                            .setCreateTime(System.currentTimeMillis());
                    List<String> partitionNames = hiveMetaStoreTableDumpInfo.getPartitionNames();

                    Map<String, ColumnStatistic> columnStatistics = identifyToColumnStats.get(dbName + "." + tableName);
                    Map<ColumnRefOperator, ColumnStatistic> columnStatisticMap = columnStatistics.entrySet().stream()
                            .collect(toImmutableMap(
                                    entry -> new ColumnRefOperator((int) idGen++, IntegerType.INT, entry.getKey(), false),
                                    Map.Entry::getValue));
                    double rowCount = hiveMetaStoreTableDumpInfo.getScanRowCount();
                    Statistics statistics = Statistics.builder()
                            .addColumnStatistics(columnStatisticMap)
                            .setOutputRowCount(rowCount)
                            .build();
                    HiveTableInfo hiveTableInfo = new HiveTableInfo(tableBuilder.build(), partitionNames,
                            statistics, Lists.newArrayList(MOCKED_FILES));
                    replayTableMap.putIfAbsent(tableName, hiveTableInfo);
                }
            }
        }

    }

    private List<Column> mockColumns(List<String> partitionColumns, List<String> dataColumns) {
        List<Column> res = dataColumns.stream().map(x -> new Column(x, StringType.STRING)).collect(Collectors.toList());
        res.addAll(partitionColumns.stream().map(x -> new Column(x, StringType.STRING)).collect(Collectors.toList()));
        return res;
    }

    @Override
    public List<String> listPartitionNames(String catalogName, String dbName, String tableName,
                                           ConnectorMetadataRequestContext requestContext) {
        Map<String, Map<String, HiveTableInfo>> dbMap = replayTableMap.get(catalogName);
        if (dbMap == null && delegate != null) {
            return delegate.listPartitionNames(catalogName, dbName, tableName, requestContext);
        }
        return dbMap.get(dbName).get(tableName).partitionNames;
    }

    @Override
    public Database getDb(ConnectContext context, String catalogName, String dbName) {
        if (CatalogMgr.isInternalCatalog(catalogName)) {
            return super.getDb(context, catalogName, dbName);
        }
        return new Database(idGen++, dbName);
    }

    @Override
    public Table getTable(ConnectContext context, String catalogName, String dbName, String tblName) {
        if (CatalogMgr.isInternalCatalog(catalogName)) {
            return super.getTable(context, catalogName, dbName, tblName);
        }

        String originalCatalog = catalogName;
        if (!CatalogMgr.ResourceMappingCatalog.isResourceMappingCatalog(catalogName)) {
            catalogName = CatalogMgr.ResourceMappingCatalog.getResourceMappingCatalogName(catalogName, "hive");
        }

        Map<String, Map<String, HiveTableInfo>> dbMap = replayTableMap.get(catalogName);
        if (dbMap == null) {
            // Not a legacy resource-mapping table this mgr owns (e.g. a modern external-catalog table served
            // by the MockedMetadataMgr the modern replay path installed). Delegate on the original name.
            if (delegate != null) {
                return delegate.getTable(context, originalCatalog, dbName, tblName);
            }
            return super.getTable(context, InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME, dbName, tblName);
        }
        Map<String, HiveTableInfo> tblMap = dbMap.get(dbName);
        HiveTableInfo tableInfo = tblMap == null ? null : tblMap.get(tblName);
        if (tableInfo != null) {
            return tableInfo.table;
        }
        // probably it's a hive view but being created in default catalog.
        return super.getTable(context, InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME, dbName, tblName);
    }

    @Override
    public Statistics getTableStatistics(OptimizerContext session,
                                         String catalogName,
                                         Table table,
                                         Map<ColumnRefOperator, Column> columns,
                                         List<PartitionKey> partitionKeys,
                                         ScalarOperator predicate) {
        String dbName = (table).getCatalogDBName();
        String tblName = (table).getCatalogTableName();
        Map<String, Map<String, HiveTableInfo>> dbMap = replayTableMap.get(catalogName);
        if (dbMap == null && delegate != null) {
            // A modern external-catalog table this mgr does not own; defer to the delegate manager.
            return delegate.getTableStatistics(session, catalogName, table, columns, partitionKeys, predicate);
        }
        Statistics.Builder resStatistics = Statistics.builder();
        Map<ColumnRefOperator, ColumnStatistic> res = new HashMap<>();
        Statistics statistics = dbMap.get(dbName).get(tblName).statistics;
        Map<ColumnRefOperator, ColumnStatistic> columnStatisticMap = statistics.getColumnStatistics();
        for (Map.Entry<ColumnRefOperator, ColumnStatistic> entry : columnStatisticMap.entrySet()) {
            for (ColumnRefOperator columnRefOperator : columns.keySet()) {
                if (columnRefOperator.getName().equalsIgnoreCase(entry.getKey().getName())) {
                    res.put(columnRefOperator, entry.getValue());
                }
            }
        }
        resStatistics.addColumnStatistics(res);
        resStatistics.setOutputRowCount(statistics.getOutputRowCount());
        return resStatistics.build();
    }

    @Override
    public Optional<ConnectorMetadata> getOptionalMetadata(String catalogName) {
        if (delegate != null && !replayTableMap.containsKey(catalogName)) {
            return delegate.getOptionalMetadata(catalogName);
        }
        return super.getOptionalMetadata(catalogName);
    }

    @Override
    public List<RemoteFileInfo> getRemoteFiles(Table table, GetRemoteFilesParams params) {
        if (table.getType() == Table.TableType.DELTALAKE) {
            return super.getRemoteFiles(table, params);
        }
        return Lists.newArrayList(MOCKED_FILES);
    }

    @Override
    public void dropTable(String catalogName, String dbName, String tblName) {
    }

    private static class HiveTableInfo {
        public final com.starrocks.catalog.Table table;
        public final List<String> partitionNames;
        public final Statistics statistics;
        private final List<RemoteFileInfo> partitions;

        public HiveTableInfo(Table table,
                             List<String> partitionNames,
                             Statistics statistics,
                             List<RemoteFileInfo> partitions) {
            this.table = table;
            this.partitionNames = partitionNames;
            this.statistics = statistics;
            this.partitions = partitions;
        }
    }
}
