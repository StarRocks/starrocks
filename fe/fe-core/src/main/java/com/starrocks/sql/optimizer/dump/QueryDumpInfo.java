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


package com.starrocks.sql.optimizer.dump;

import com.google.common.base.Preconditions;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Resource;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.View;
import com.starrocks.common.Pair;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.optimizer.MaterializedViewOptimizer;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.statistics.ColumnDict;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.IMinMaxStatsMgr;
import com.starrocks.sql.optimizer.statistics.Statistics;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class QueryDumpInfo implements DumpInfo {
    private String originStmt = "";

    private StatementBase statementBase;
    private final Set<Resource> resourceSet = new HashSet<>();
    // tableId-><dbName, table>
    private final Map<Long, Pair<String, Table>> tableMap = new LinkedHashMap<>();
    // resourceName->dbName->tableName->externalTable
    private final Map<String, Map<String, Map<String, HiveMetaStoreTableDumpInfo>>> hmsTableMap = new HashMap<>();
    // viewId-><dbName, view>
    private final Map<Long, Pair<String, View>> viewMap = new LinkedHashMap<>();
    // dbName.tableName->partitionName->partitionRowCount
    private final Map<String, Map<String, Long>> partitionRowCountMap = new HashMap<>();
    // tableName->columnName->column statistics
    private final Map<String, Map<String, ColumnStatistic>> tableStatisticsMap = new HashMap<>();
    // dbName.tableName -> columnName -> low-cardinality global dictionary captured for the query. Keyed by name
    // (not the numeric column id) so it survives replay, where the table is recreated with a new id.
    private final Map<String, Map<String, ColumnDict>> tableGlobalDictMap = new HashMap<>();
    // dbName.tableName -> columnName -> column min/max captured for the query. Same name-keying rationale as
    // tableGlobalDictMap. Drives the meta-scan / group-by-compressed-key rewrites on replay.
    private final Map<String, Map<String, IMinMaxStatsMgr.ColumnMinMax>> tableColumnMinMaxMap = new HashMap<>();
    // tableName->representative partition values (one tuple per concrete partition). Only populated for tables
    // whose CREATE TABLE omits partition definitions (automatic/expression partitioning), so replay can
    // recreate those partitions and match the per-partition row counts. Each inner list is one partition's
    // value tuple (a single element for single-column partitioning).
    private final Map<String, List<List<String>>> tableToAutomaticPartitionValues = new HashMap<>();
    // db.table -> external catalog name, captured for connector (iceberg/hive/...) tables so replay can
    // recreate the real external catalog directly instead of inferring it from the "resource" DDL property or
    // the catalog.db.table references in the SQL. Only emitted by newer dumps; absent for older ones (replay
    // then falls back to recovering the catalog from the SQL, keeping backward compatibility).
    private final Map<String, String> externalTableCatalogMap = new LinkedHashMap<>();
    // db.table -> total row count the connector reported for an external table. Iceberg has no other place to
    // record it (unlike hive's hms scanRowCount), and without it replay falls back to a tiny default that
    // clamps every column NDV and cardinality. Only emitted by newer dumps.
    private final Map<String, Long> externalTableRowCountMap = new LinkedHashMap<>();
    private final Map<String, Map<String, Double>> connectorColumnScanRowCounts = new HashMap<>();
    // db.table -> column -> row count of that column's ANALYZE statistics (ConnectorTableColumnStats), for the
    // external tables whose scan statistics came from ANALYZE rather than from the connector. On that path the
    // scan row count is the max over the scanned columns, each SAMPLE-analyzed column extrapolated from its own
    // sampled partitions, so no single table-level count can reproduce it. Presence also tells replay that the
    // statistics came from ANALYZE. Only emitted by newer dumps.
    private final Map<String, Map<String, Long>> externalColumnRowCountMap = new LinkedHashMap<>();
    // db.table -> iceberg table format version. Replay rebuilds the table with it, since some rewrites depend on
    // it (e.g. global late materialization needs V3). Only emitted by newer dumps; replay defaults to V1.
    private final Map<String, Integer> externalTableFormatVersionMap = new LinkedHashMap<>();
    // db.table -> iceberg partition-spec transforms (e.g. "lo_orderdate" for identity, "day(dt)"), so replay
    // rebuilds a real PartitionSpec instead of an empty (unpartitioned) one.
    private final Map<String, List<String>> externalTablePartitionSpecMap = new LinkedHashMap<>();
    // db.table -> iceberg partition names ("col=value"), so replay recreates the partitions and reproduces
    // partition pruning (partitions=X/Y). Only emitted by newer dumps for partitioned iceberg tables.
    private final Map<String, List<String>> externalTablePartitionNameMap = new LinkedHashMap<>();
    // tableName->createTableStmt
    private final Map<String, String> createTableStmtMap = new LinkedHashMap<>();
    // viewName->createViewStmt
    private final Map<String, String> createViewStmtMap = new LinkedHashMap<>();

    private final List<String> createResourceStmtList = new ArrayList<>();

    private final List<String> exceptionList = new ArrayList<>();
    private int beNum;
    // Alive execution nodes the query could run on, only recorded for shared-data clusters. 0 if not recorded.
    private int execNodeNumber;

    // Be core stat
    private int cachedAvgNumCores = -1;
    private final Map<Long, Integer> numCoresPerBe = Maps.newHashMap();
    // Be core stat v2
    // warehouseId -> (beId -> numOfCores)
    private final Map<Long, Map<Long, Integer>> numCoresPerWarehouse = Maps.newHashMap();
    private final Map<Long, Integer> cachedAvgNumCoresPerWarehouse = Maps.newHashMap();
    private long currentWarehouseId = WarehouseManager.DEFAULT_WAREHOUSE_ID;

    private SessionVariable sessionVariable;
    private final ConnectContext connectContext;

    private String explainInfo = "";

    private boolean desensitizedInfo;

    public QueryDumpInfo(ConnectContext context) {
        this.connectContext = context;
        this.sessionVariable = context.getSessionVariable();
    }

    public QueryDumpInfo() {
        this.connectContext = null;
        this.sessionVariable = GlobalStateMgr.getCurrentState().getVariableMgr().newSessionVariable();
    }

    @Override
    public void setOriginStmt(String stmt) {
        originStmt = stmt;
    }

    public String getOriginStmt() {
        return originStmt;
    }

    @Override
    public void setStatement(StatementBase statement) {
        this.statementBase = statement;
    }

    public StatementBase getStatement() {
        return statementBase;
    }

    public SessionVariable getSessionVariable() {
        return sessionVariable;
    }

    public void setSessionVariable(SessionVariable sessionVariable) {
        this.sessionVariable = sessionVariable;
    }

    @Override
    public void addTable(String dbName, Table table) {
        if (tableMap.containsKey(table.getId())) {
            return;
        }

        if (table instanceof MaterializedView) {
            String queryExcludingMVNames = connectContext.getSessionVariable().getQueryExcludingMVNames();
            // Disable mv rewrite just like `MVPCTBasedRefreshProcessor`.
            connectContext.getSessionVariable().setQueryExcludingMVNames(table.getName());
            {
                MaterializedViewOptimizer mvOptimizer = new MaterializedViewOptimizer();
                // NOTE: Since materialized view support unique/foreign constraints, we use `optimize` here to visit
                // all dependent tables again to add it into `dump info`.
                // NOTE: The optimizer should not contain self to avoid stack overflow.
                mvOptimizer.optimize((MaterializedView) table, connectContext);
                tableMap.put(table.getId(), new Pair<>(dbName, table));
            }
            connectContext.getSessionVariable().setQueryExcludingMVNames(queryExcludingMVNames);
        } else {
            tableMap.put(table.getId(), new Pair<>(dbName, table));
        }
    }

    @Override
    public void addPartitionRowCount(Table table, String partition, long rowCount) {
        String tableName = getTableName(table.getId());
        addPartitionRowCount(tableName, partition, rowCount);
    }

    public void setCachedAvgNumCores(int cores) {
        cachedAvgNumCores = cores;
    }

    public int getCachedAvgNumCores() {
        return this.cachedAvgNumCores;
    }

    public void addNumCoresPerBe(Map<Long, Integer> numCoresPerBe) {
        this.numCoresPerBe.putAll(numCoresPerBe);
    }

    public Map<Long, Integer> getNumCoresPerBe() {
        return this.numCoresPerBe;
    }

    public void addWarehouseBeCoreStat(long warehouseId, int cachedAvgNumCores, Map<Long, Integer> numCoresPerBe) {
        cachedAvgNumCoresPerWarehouse.put(warehouseId, cachedAvgNumCores);
        numCoresPerWarehouse.put(warehouseId, new HashMap<>(numCoresPerBe));
    }

    public Map<Long, Integer> getCachedAvgNumCoresPerWarehouse() {
        return cachedAvgNumCoresPerWarehouse;
    }

    public Map<Long, Map<Long, Integer>> getNumCoresPerWarehouse() {
        return numCoresPerWarehouse;
    }

    public void setCurrentWarehouseId(long currentWarehouseId) {
        this.currentWarehouseId = currentWarehouseId;
    }

    public long getCurrentWarehouseId() {
        return currentWarehouseId;
    }

    @Override
    public void addResource(Resource resource) {
        resourceSet.add(resource);
    }

    public Set<Resource> getResourceSet() {
        return resourceSet;
    }

    @Override
    public void addView(String dbName, View view) {
        viewMap.put(view.getId(), new Pair<>(dbName, view));
    }

    @Override
    public void reset() {
        this.originStmt = "";
        this.tableMap.clear();
        this.partitionRowCountMap.clear();
        this.tableStatisticsMap.clear();
        this.externalTableRowCountMap.clear();
        this.connectorColumnScanRowCounts.clear();
        this.tableGlobalDictMap.clear();
        this.tableColumnMinMaxMap.clear();
        this.createTableStmtMap.clear();
        this.numCoresPerBe.clear();
        this.numCoresPerWarehouse.clear();
        this.cachedAvgNumCoresPerWarehouse.clear();
        this.currentWarehouseId = WarehouseManager.DEFAULT_WAREHOUSE_ID;
        this.resourceSet.clear();
        this.hmsTableMap.clear();
        this.exceptionList.clear();
    }

    public void addPartitionRowCount(String tableName, String partition, long rowCount) {
        if (!partitionRowCountMap.containsKey(tableName)) {
            partitionRowCountMap.put(tableName, new HashMap<>());
        }
        partitionRowCountMap.get(tableName).put(partition, rowCount);
    }

    public Map<String, Map<String, Long>> getPartitionRowCountMap() {
        return partitionRowCountMap;
    }

    public HiveMetaStoreTableDumpInfo getHMSTable(String resourceName, String dbName, String tableName) {
        return hmsTableMap.computeIfAbsent(resourceName, x -> new HashMap<>())
                .computeIfAbsent(dbName, x -> new HashMap<>())
                .computeIfAbsent(tableName, x -> new HiveTableDumpInfo());
    }

    @Override
    public Map<String, Map<String, Map<String, HiveMetaStoreTableDumpInfo>>> getHmsTableMap() {
        return hmsTableMap;
    }

    @Override
    public void addHMSTable(String resourceName, String dbName, String tableName) {
        addHMSTable(resourceName, dbName, tableName, new HiveTableDumpInfo());
    }

    public void addHMSTable(String resourceName, String dbName, String tableName, HiveMetaStoreTableDumpInfo dumpInfo) {
        hmsTableMap.putIfAbsent(resourceName, new HashMap<>());
        Map<String, Map<String, HiveMetaStoreTableDumpInfo>> dbTable = hmsTableMap.get(resourceName);
        dbTable.putIfAbsent(dbName, new HashMap<>());
        Map<String, HiveMetaStoreTableDumpInfo> tableMap = dbTable.get(dbName);
        tableMap.putIfAbsent(tableName, dumpInfo);
    }

    @Override
    public void addTableStatistics(Table table, String column, ColumnStatistic columnStatistic) {
        addTableStatistics(getTableName(table.getId()), column, columnStatistic);
    }

    @Override
    public void addConnectorScanStatistics(Table table, Map<ColumnRefOperator, Column> columns, Statistics statistics) {
        if (!tableMap.containsKey(table.getId())) {
            return;
        }
        String tableName = getTableName(table.getId());
        double rowCount = statistics.getOutputRowCount();
        boolean validRowCount = Double.isFinite(rowCount) && rowCount >= 0;
        if (validRowCount) {
            externalTableRowCountMap.merge(tableName, (long) rowCount, Math::max);
        }
        Map<String, Double> scanSizes = connectorColumnScanRowCounts.computeIfAbsent(tableName, key -> new HashMap<>());
        statistics.getColumnStatistics().forEach((ref, statistic) -> {
            Column column = columns.get(ref);
            if (column != null && statistic != null) {
                String name = column.getName();
                double scanSize = validRowCount ? rowCount : Double.NEGATIVE_INFINITY;
                if (!scanSizes.containsKey(name) || scanSize > scanSizes.get(name)) {
                    scanSizes.put(name, scanSize);
                    addTableStatistics(tableName, name, statistic);
                }
            }
        });
    }

    public void addTableStatistics(String tableName, String column, ColumnStatistic columnStatistic) {
        if (!tableStatisticsMap.containsKey(tableName)) {
            tableStatisticsMap.put(tableName, new HashMap<>());
        }
        tableStatisticsMap.get(tableName).put(column, columnStatistic);
    }

    @Override
    public void addTableGlobalDict(Table table, String column, ColumnDict columnDict) {
        addTableGlobalDict(getTableName(table.getId()), column, columnDict);
    }

    public void addTableGlobalDict(String tableName, String column, ColumnDict columnDict) {
        tableGlobalDictMap.computeIfAbsent(tableName, k -> new HashMap<>()).put(column, columnDict);
    }

    public Map<String, Map<String, ColumnDict>> getTableGlobalDictMap() {
        return tableGlobalDictMap;
    }

    @Override
    public void addColumnMinMax(Table table, String column, IMinMaxStatsMgr.ColumnMinMax minMax) {
        addColumnMinMax(getTableName(table.getId()), column, minMax);
    }

    public void addColumnMinMax(String tableName, String column, IMinMaxStatsMgr.ColumnMinMax minMax) {
        tableColumnMinMaxMap.computeIfAbsent(tableName, k -> new HashMap<>()).put(column, minMax);
    }

    public Map<String, Map<String, IMinMaxStatsMgr.ColumnMinMax>> getTableColumnMinMaxMap() {
        return tableColumnMinMaxMap;
    }

    // Shared capture entry for the optimizer rules that consume IMinMaxStatsMgr (meta-scan / group-by
    // compressed-key / monotonic-function rewrites). Records the accepted min/max iff this query is being
    // dumped -- gated on a real QueryDumpInfo (also covers the failure/virtual dump), inert otherwise.
    public static void captureColumnMinMax(ConnectContext connectContext, Table table, String column,
                                           IMinMaxStatsMgr.ColumnMinMax minMax) {
        // Only internal OLAP tables are supported (replay seeds ColumnMinMaxMgr). External/iceberg min/max
        // (IcebergColumnMinMaxMgr) is not captured, so a non-OlapTable is skipped here rather than dumped.
        if (table instanceof OlapTable && connectContext != null
                && connectContext.getDumpInfo() instanceof QueryDumpInfo dumpInfo) {
            dumpInfo.addColumnMinMax(table, column, minMax);
        }
    }

    public Map<String, Map<String, ColumnStatistic>> getTableStatisticsMap() {
        return tableStatisticsMap;
    }

    public void addAutomaticPartitionValues(String tableName, List<List<String>> partitionValues) {
        tableToAutomaticPartitionValues.put(tableName, partitionValues);
    }

    public Map<String, List<List<String>>> getAutomaticPartitionValuesMap() {
        return tableToAutomaticPartitionValues;
    }

    public Map<Long, Pair<String, Table>> getTableMap() {
        return tableMap;
    }

    public Map<Long, Pair<String, View>> getViewMap() {
        return viewMap;
    }

    public void addExternalTableCatalog(String dbAndTable, String catalogName) {
        externalTableCatalogMap.put(dbAndTable, catalogName);
    }

    public Map<String, String> getExternalTableCatalogMap() {
        return externalTableCatalogMap;
    }

    public void addExternalTableRowCount(Table table, long rowCount) {
        externalTableRowCountMap.put(getTableName(table.getId()), rowCount);
    }

    public void addExternalTableRowCount(String dbAndTable, long rowCount) {
        externalTableRowCountMap.put(dbAndTable, rowCount);
    }

    public Map<String, Long> getExternalTableRowCountMap() {
        return externalTableRowCountMap;
    }

    @Override
    public void addExternalColumnRowCount(Table table, String column, long rowCount) {
        if (tableMap.containsKey(table.getId())) {
            addExternalColumnRowCount(getTableName(table.getId()), column, rowCount);
        }
    }

    public void addExternalColumnRowCount(String dbAndTable, String column, long rowCount) {
        externalColumnRowCountMap.computeIfAbsent(dbAndTable, k -> new LinkedHashMap<>()).put(column, rowCount);
    }

    public Map<String, Map<String, Long>> getExternalColumnRowCountMap() {
        return externalColumnRowCountMap;
    }

    @Override
    public void addExternalTableFormatVersion(Table table, int formatVersion) {
        externalTableFormatVersionMap.put(getTableName(table.getId()), formatVersion);
    }

    public void addExternalTableFormatVersion(String dbAndTable, int formatVersion) {
        externalTableFormatVersionMap.put(dbAndTable, formatVersion);
    }

    public Map<String, Integer> getExternalTableFormatVersionMap() {
        return externalTableFormatVersionMap;
    }

    public void addExternalTablePartitions(Table table, List<String> partitionSpec, List<String> partitionNames) {
        addExternalTablePartitions(getTableName(table.getId()), partitionSpec, partitionNames);
    }

    public void addExternalTablePartitions(String dbAndTable, List<String> partitionSpec,
                                           List<String> partitionNames) {
        externalTablePartitionSpecMap.put(dbAndTable, partitionSpec);
        externalTablePartitionNameMap.put(dbAndTable, partitionNames);
    }

    public Map<String, List<String>> getExternalTablePartitionSpecMap() {
        return externalTablePartitionSpecMap;
    }

    public Map<String, List<String>> getExternalTablePartitionNameMap() {
        return externalTablePartitionNameMap;
    }

    public Map<String, String> getCreateTableStmtMap() {
        return createTableStmtMap;
    }

    public Map<String, String> getCreateViewStmtMap() {
        return createViewStmtMap;
    }

    // return table full name
    public String getTableName(long tableId) {
        Table table = tableMap.get(tableId).second;
        Preconditions.checkState(table != null);
        return tableMap.get(tableId).first + "." + tableMap.get(tableId).second.getName();
    }

    public void addTableCreateStmt(String tableName, String createTableStmt) {
        createTableStmtMap.put(tableName, createTableStmt);
    }

    public void addViewCreateStmt(String viewName, String createViewStmt) {
        createViewStmtMap.put(viewName, createViewStmt);
    }

    public void addResourceCreateStmt(String resourceCreateStmt) {
        createResourceStmtList.add(resourceCreateStmt);
    }

    public List<String> getCreateResourceStmtList() {
        return createResourceStmtList;
    }

    @Override
    public void addException(String exception) {
        this.exceptionList.add(exception);
    }

    public List<String> getExceptionList() {
        return this.exceptionList;
    }

    public void setBeNum(int beNum) {
        this.beNum = beNum;
    }

    public int getBeNum() {
        return this.beNum;
    }

    public void setExecNodeNumber(int execNodeNumber) {
        this.execNodeNumber = execNodeNumber;
    }

    public int getExecNodeNumber() {
        return this.execNodeNumber;
    }

    public boolean isDesensitizedInfo() {
        return desensitizedInfo;
    }

    @Override
    public void setDesensitizedInfo(boolean desensitizedInfo) {
        this.desensitizedInfo = desensitizedInfo;
    }

    public String getExplainInfo() {
        return explainInfo;
    }

    @Override
    public void setExplainInfo(String explainInfo) {
        this.explainInfo = explainInfo;
    }
}
