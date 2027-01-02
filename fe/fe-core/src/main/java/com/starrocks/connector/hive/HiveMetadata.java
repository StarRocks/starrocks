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

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.common.AlreadyExistsException;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.Version;
import com.starrocks.common.profile.Timer;
import com.starrocks.common.profile.Tracers;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.ConnectorMetadataRequestContext;
import com.starrocks.connector.ConnectorProperties;
import com.starrocks.connector.GetRemoteFilesParams;
import com.starrocks.connector.HdfsEnvironment;
import com.starrocks.connector.HivePartitionDataInfo;
import com.starrocks.connector.PartitionInfo;
import com.starrocks.connector.PartitionUtil;
import com.starrocks.connector.RemoteFileDesc;
import com.starrocks.connector.RemoteFileInfo;
import com.starrocks.connector.RemoteFileInfoSource;
import com.starrocks.connector.RemoteFileOperations;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.hive.PartitionUpdate.UpdateMode;
import com.starrocks.connector.statistics.ConnectorMetadataSummary;
import com.starrocks.connector.statistics.ConnectorMetadataSummaryStore;
import com.starrocks.connector.statistics.ConnectorPartitionSummary;
import com.starrocks.connector.statistics.IdentityPartitionCount;
import com.starrocks.connector.statistics.IdentityPartitionSource;
import com.starrocks.connector.statistics.SummaryLineage;
import com.starrocks.connector.statistics.TableChangesSince;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.metric.ConnectorMetricsMgr;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.ShowResultSet;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.AddPartitionClause;
import com.starrocks.sql.ast.AlterClause;
import com.starrocks.sql.ast.AlterTableStmt;
import com.starrocks.sql.ast.CreateTableLikeStmt;
import com.starrocks.sql.ast.CreateTableStmt;
import com.starrocks.sql.ast.DropTableStmt;
import com.starrocks.sql.ast.SingleItemListPartitionDesc;
import com.starrocks.sql.ast.TruncateTablePartitionStmt;
import com.starrocks.sql.ast.TruncateTableStmt;
import com.starrocks.sql.ast.expression.BinaryPredicate;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsRequest;
import com.starrocks.statistic.ExternalFullStatisticsCollectJob;
import com.starrocks.statistic.StatisticUtils;
import com.starrocks.thrift.THiveFileInfo;
import com.starrocks.thrift.TSinkCommitInfo;
import org.apache.commons.lang.exception.ExceptionUtils;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.net.URI;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.starrocks.catalog.Table.TableType.HIVE;
import static com.starrocks.common.profile.Tracers.Module.EXTERNAL;
import static com.starrocks.connector.PartitionUtil.toHivePartitionName;
import static com.starrocks.connector.PartitionUtil.toPartitionValues;
import static com.starrocks.server.CatalogMgr.ResourceMappingCatalog.isResourceMappingCatalog;

public class HiveMetadata implements ConnectorMetadata {
    private static final Logger LOG = LogManager.getLogger(HiveMetadata.class);
    public static final String STARROCKS_QUERY_ID = "starrocks_query_id";
    private final String catalogName;
    private final HdfsEnvironment hdfsEnvironment;
    private final HiveMetastoreOperations hmsOps;
    private final RemoteFileOperations fileOps;
    private final HiveStatisticsProvider statisticsProvider;
    private final Optional<HiveCacheUpdateProcessor> cacheUpdateProcessor;
    private Executor updateExecutor;
    private final ConnectorProperties properties;

    public HiveMetadata(String catalogName,
                        HdfsEnvironment hdfsEnvironment,
                        HiveMetastoreOperations hmsOps,
                        RemoteFileOperations fileOperations,
                        HiveStatisticsProvider statisticsProvider,
                        Optional<HiveCacheUpdateProcessor> cacheUpdateProcessor,
                        Executor updateExecutor,
                        ConnectorProperties properties) {
        this.catalogName = catalogName;
        this.hdfsEnvironment = hdfsEnvironment;
        this.hmsOps = hmsOps;
        this.fileOps = fileOperations;
        this.statisticsProvider = statisticsProvider;
        this.cacheUpdateProcessor = cacheUpdateProcessor;
        this.updateExecutor = updateExecutor;
        this.properties = properties;
    }

    @Deprecated
    public HiveMetadata(String catalogName,
                        HdfsEnvironment hdfsEnvironment,
                        HiveMetastoreOperations hmsOps,
                        RemoteFileOperations fileOperations,
                        HiveStatisticsProvider statisticsProvider,
                        Optional<HiveCacheUpdateProcessor> cacheUpdateProcessor,
                        Executor updateExecutor,
                        Executor refreshOthersFeExecutor,
                        ConnectorProperties properties) {
        this(catalogName, hdfsEnvironment, hmsOps, fileOperations, statisticsProvider, cacheUpdateProcessor,
                updateExecutor, properties);
    }

    @Override
    public Table.TableType getTableType() {
        return HIVE;
    }

    @Override
    public List<String> listDbNames(ConnectContext context) {
        return hmsOps.getAllDatabaseNames();
    }

    @Override
    public void createDb(ConnectContext context, String dbName, Map<String, String> properties) throws AlreadyExistsException {
        if (dbExists(new ConnectContext(), dbName)) {
            throw new AlreadyExistsException("Database Already Exists");
        }
        hmsOps.createDb(dbName, properties);
    }

    @Override
    public void dropDb(ConnectContext context, String dbName, boolean isForceDrop) throws MetaNotFoundException {
        if (listTableNames(context, dbName).size() != 0) {
            throw new StarRocksConnectorException("Database %s not empty", dbName);
        }

        hmsOps.dropDb(dbName, isForceDrop);
    }

    @Override
    public Database getDb(ConnectContext context, String dbName) {
        Database database;
        try {
            database = hmsOps.getDb(dbName);
        } catch (Exception e) {
            LOG.error("Failed to get hive database [{}.{}]", catalogName, dbName, e);
            return null;
        }

        return database;
    }

    @Override
    public List<String> listTableNames(ConnectContext context, String dbName) {
        return hmsOps.getAllTableNames(dbName);
    }

    @Override
    public boolean createTable(ConnectContext context, CreateTableStmt stmt) throws DdlException {
        return hmsOps.createTable(stmt);
    }

    @Override
    public void createTableLike(CreateTableLikeStmt stmt) throws DdlException {
        hmsOps.createTableLike(stmt);
    }

    @Override
    public void truncateTable(TruncateTableStmt truncateTableStmt, ConnectContext context) throws DdlException {
        String dbName = truncateTableStmt.getDbName();
        String tableName = truncateTableStmt.getTblName();

        Table table = getTable(context, dbName, tableName);
        if (table == null) {
            throw new DdlException("Table [" + tableName + "] does not exist");
        }

        if (!(table instanceof HiveTable hiveTable)) {
            throw new DdlException("Table [" + tableName + "] is not a Hive table");
        }

        if (hiveTable.getHiveTableType() != HiveTable.HiveTableType.MANAGED_TABLE) {
            throw new StarRocksConnectorException("Only managed Hive table support truncate operation, table type is %s",
                    hiveTable.getHiveTableType());
        }

        List<String> locations = Lists.newArrayList();
        if (truncateTableStmt instanceof TruncateTablePartitionStmt truncateTablePartitionStmt) {
            // truncate partitions data
            locations.addAll(filterTruncatePartitions(truncateTablePartitionStmt, hiveTable, context));
        } else if (hiveTable.isUnPartitioned()) {
            // truncate whole unpartitioned table data
            String tableLocation = hiveTable.getTableLocation();
            locations.add(tableLocation);
        } else {
            // truncate whole partitioned table data
            List<String> partitionNames = hmsOps.getPartitionKeys(dbName, tableName);
            hmsOps.getPartitionByNames(hiveTable, partitionNames).values().forEach(partition -> {
                locations.add(partition.getFullPath());
            });
        }

        try {
            fileOps.truncateLocations(locations);
            refreshTable(dbName, hiveTable, null, true);
        } finally {
            // Deleted files are not restored on failure: the other FEs must drop the table either way
            notifyOthersFeTableChanged(hiveTable);
        }
    }

    // A Hive write or DDL (DROP TABLE, ADD PARTITION) logs no edit log entry, so the journal wait of a forwarded
    // statement does nothing for it: dispatch the asynchronous refresh of the other FEs, which also reaches an FE of
    // an earlier version, and make them drop the pre-change table before the statement returns, so that a read on
    // any FE sees the change. An empty partition list refreshes the whole table. Never throws.
    private void notifyOthersFeTableChanged(HiveTable table, List<String> partitionNames) {
        // The metastore names, which the other FEs' cache keys use
        TableName tableName = new TableName(catalogName, table.getCatalogDBName(), table.getCatalogTableName());
        LOG.info("Tell the other FEs that hive table {}.{}.{} changed, partitions {}", tableName.getCatalog(),
                tableName.getDb(), tableName.getTbl(), partitionNames);
        GlobalStateMgr.getCurrentState().notifyOthersFeTableChanged(tableName, partitionNames,
                Config.external_table_commit_invalidate_other_fe_timeout_ms);
    }

    private void notifyOthersFeTableChanged(HiveTable table) {
        notifyOthersFeTableChanged(table, new ArrayList<>());
    }

    private List<String> filterTruncatePartitions(TruncateTablePartitionStmt stmt, HiveTable table,
                                                  ConnectContext context) throws DdlException {

        if (table.isUnPartitioned()) {
            throw new StarRocksConnectorException("Table [" + table.getName() + "] is not partitioned, " +
                    "cannot truncate partitions");
        }

        List<String> partitionColNames = stmt.getKeyPartitionRef().getPartitionColNames();
        if (partitionColNames.stream().anyMatch(p -> !table.getPartitionColumnNames().contains(p))) {
            throw new DdlException("partition names in partition spec do not match table partition columns");
        }

        List<Expr> predicates = Lists.newArrayList();
        for (int index = 0; index < partitionColNames.size(); index++) {
            String partitionColName = partitionColNames.get(index);
            Expr partitionColValueExpr = stmt.getKeyPartitionRef().getPartitionColValues().get(index);
            BinaryPredicate eqPredicate = new BinaryPredicate(BinaryType.EQ,
                    new SlotRef(new TableName(stmt.getCatalogName(), stmt.getDbName(), stmt.getTblName()), partitionColName),
                    partitionColValueExpr);
            predicates.add(eqPredicate);
        }
        Expr partitionFilter = ExprUtils.compoundAnd(predicates);

        List<PartitionKey> partitionKeys = partitionFilter != null ?
                PartitionUtil.getFilteredPartitionKeys(context, table, partitionFilter) : null;
        if (partitionKeys == null || partitionKeys.isEmpty()) {
            throw new StarRocksConnectorException("No partitions matched the partition filter");
        }

        List<String> partitionLocations = Lists.newArrayList();
        hmsOps.getPartitionByPartitionKeys(table, partitionKeys).values().forEach(partition -> {
            partitionLocations.add(partition.getFullPath());
        });

        return partitionLocations;
    }

    @Override
    public void dropTable(ConnectContext context, DropTableStmt stmt) throws DdlException {
        String dbName = stmt.getDbName();
        String tableName = stmt.getTableName();
        if (isResourceMappingCatalog(catalogName)) {
            Table table = GlobalStateMgr.getCurrentState()
                    .getLocalMetastore().getTable(dbName, tableName);
            if (table != null) {
                cacheUpdateProcessor.ifPresent(processor -> processor.invalidateTable(
                        table.getCatalogDBName(), table.getCatalogTableName(), table));
            }
        } else {
            HiveTable hiveTable = null;
            try {
                hiveTable = (HiveTable) getTable(new ConnectContext(), dbName, tableName);
            } catch (Exception e) {
                // ignore not found exception
            }
            if (hiveTable == null && stmt.isSetIfExists()) {
                LOG.warn("Table {}.{} doesn't exist", dbName, tableName);
                return;
            }
            if (hiveTable.getHiveTableType() == HiveTable.HiveTableType.MANAGED_TABLE && !stmt.isForceDrop()) {
                throw new DdlException(String.format("Table location will be cleared." +
                        " 'Force' must be set when dropping a hive table." +
                        " Please execute 'drop table %s.%s.%s force'", stmt.getCatalogName(), dbName, tableName));
            }

            hmsOps.dropTable(dbName, tableName);
            try {
                // The metastore drop only clears this FE's metastore cache: a table re-created at the same location
                // would otherwise be planned with the dropped table's file lists
                invalidateTableForRead(dbName, hiveTable);
                // Before the wait below: the statistics are keyed by name, and a table re-created meanwhile must keep
                // its own
                StatisticUtils.dropStatisticsAfterDropTable(hiveTable);
            } finally {
                // Otherwise the other FEs keep serving the dropped table, and a table re-created under its name
                notifyOthersFeTableChanged(hiveTable);
            }
        }
    }

    @Override
    public Table getTable(ConnectContext context, String dbName, String tblName) {
        Table table;
        try {
            table = hmsOps.getTable(dbName, tblName);
        } catch (StarRocksConnectorException e) {
            LOG.error("Failed to get hive table [{}.{}.{}]", catalogName, dbName, tblName, e);
            throw e;
        } catch (Exception e) {
            LOG.error("Failed to get hive table [{}.{}.{}]", catalogName, dbName, tblName, e);
            Throwable ce = ExceptionUtils.getRootCause(e);
            String errMsg = ce != null ? ce.getMessage() : e.getMessage();
            throw new StarRocksConnectorException(String.format("Failed to get hive table %s.%s.%s. %s",
                    catalogName, dbName, tblName, errMsg), e);
        }

        return table;
    }

    @Override
    public boolean tableExists(ConnectContext context, String dbName, String tblName) {
        return hmsOps.tableExists(dbName, tblName);
    }

    @Override
    public List<String> listPartitionNames(String dbName, String tblName, ConnectorMetadataRequestContext requestContext) {
        return hmsOps.getPartitionKeys(dbName, tblName);
    }

    @Override
    public List<String> listPartitionNamesByValue(String dbName, String tblName,
                                                  List<Optional<String>> partitionValues) {
        return hmsOps.getPartitionKeysByValue(dbName, tblName, partitionValues);
    }

    @Override
    public Optional<List<String>> listPartitionNamesByFilter(String dbName, String tblName, String filter) {
        if (!properties.enableHmsPartitionFilterPushdown()) {
            return Optional.empty();
        }
        int maxPartitions = properties.getHmsPartitionFilterPushdownMaxPartitions();
        if (maxPartitions == 0) {
            return Optional.empty();
        }
        return hmsOps.getPartitionKeysByFilter(dbName, tblName, filter, maxPartitions);
    }

    private List<Partition> buildGetRemoteFilesPartitions(Table table, GetRemoteFilesParams params) {
        ImmutableList.Builder<Partition> partitions = ImmutableList.builder();
        if (table.isUnPartitioned()) {
            partitions.add(hmsOps.getPartition(table.getCatalogDBName(), table.getCatalogTableName(), Lists.newArrayList()));
        } else {
            // convert partition keys to partition names.
            // and handle partition names in following code.
            // in most cases, we use partition keys. but in some cases,  we use partition names.
            // so partition keys has higher priority than partition names.
            List<String> partitionNames = params.getPartitionNames();
            if (params.getPartitionKeys() != null) {
                partitionNames =
                        params.getPartitionKeys().stream().map(x -> toHivePartitionName(table.getPartitionColumnNames(), x))
                                .collect(
                                        Collectors.toList());
            }
            // check existences
            Map<String, Partition> existingPartitions = hmsOps.getPartitionByNames(table, partitionNames);
            for (String hivePartitionName : partitionNames) {
                Partition partition = existingPartitions.get(hivePartitionName);
                if (partition != null) {
                    partitions.add(partition);
                } else if (params.isCheckPartitionExistence()) {
                    LOG.error("Partition {} doesn't exist", hivePartitionName);
                    throw new StarRocksConnectorException("Partition %s doesn't exist", hivePartitionName);
                }
            }
        }
        return partitions.build();
    }

    @Override
    public List<RemoteFileInfo> getRemoteFiles(Table table, GetRemoteFilesParams params) {
        List<Partition> partitions = buildGetRemoteFilesPartitions(table, params);

        boolean useCache = true;
        // if we disable cache explicitly
        if (!params.isUseCache()) {
            useCache = false;
        }

        GetRemoteFilesParams updatedParams = params.copy();
        updatedParams.setUseCache(useCache);
        return fileOps.getRemoteFiles(table, partitions, updatedParams);
    }

    @Override
    public RemoteFileInfoSource getRemoteFilesAsync(Table table, GetRemoteFilesParams params) {
        return fileOps.getRemoteFilesAsync(table, params, (p) -> this.buildGetRemoteFilesPartitions(table, p));
    }

    public Optional<Map<String, Optional<HivePartitionDataInfo>>> getHivePartitionDataInfos(
            HiveTable table, List<String> partitionNames, int partitionLimit) {
        String scheme = Optional.ofNullable(URI.create(table.getTableLocation()).getScheme())
                .orElse("")
                .toUpperCase(Locale.ROOT);
        List<String> partitionNamesToFetch = partitionNames;
        if (partitionLimit >= 0 && partitionLimit < partitionNames.size()) {
            partitionNamesToFetch = partitionNames.subList(partitionNames.size() - partitionLimit, partitionNames.size());
        }

        switch (scheme) {
            case "HDFS":
                return Optional.of(getPartitionDataInfosByDirectoryMtime(table, partitionNamesToFetch));
            case "OSS":
            case "S3":
                return Optional.of(getPartitionDataInfosByRemoteFiles(table, partitionNamesToFetch));
            default:
                return Optional.empty();
        }
    }

    @Override
    public List<PartitionInfo> getPartitions(Table table, List<String> partitionNames) {
        if (table.isUnPartitioned()) {
            return Lists.newArrayList(hmsOps.getPartition(table.getCatalogDBName(), table.getCatalogTableName(),
                    Lists.newArrayList()));
        } else {
            ImmutableList.Builder<PartitionInfo> partitions = ImmutableList.builder();
            Map<String, Partition> partitionMap = hmsOps.getPartitionByNames(table, partitionNames);
            partitionNames.forEach(partitionName -> partitions.add(partitionMap.get(partitionName)));
            return partitions.build();
        }
    }

    private Map<String, Optional<HivePartitionDataInfo>> getPartitionDataInfosByDirectoryMtime(
            Table table, List<String> partitionNames) {
        Map<String, Optional<HivePartitionDataInfo>> partitionDataInfos = Maps.newLinkedHashMap();
        partitionNames.forEach(partitionName -> partitionDataInfos.put(partitionName, Optional.empty()));

        Map<String, Partition> existingPartitions = hmsOps.getPartitionByNames(table, partitionNames);
        List<String> existingPartitionNames = new ArrayList<>();
        List<Path> paths = new ArrayList<>();
        for (String partitionName : partitionNames) {
            Partition partition = existingPartitions.get(partitionName);
            if (partition != null) {
                existingPartitionNames.add(partitionName);
                paths.add(new Path(partition.getFullPath()));
            }
        }
        if (paths.isEmpty()) {
            return partitionDataInfos;
        }

        // HDFS exposes directory-level modification time, so MV repair can cheaply detect changes
        // without listing every file under each partition directory.
        FileStatus[] fileStatuses = fileOps.getFileStatus(paths.toArray(new Path[0]));
        for (int i = 0; i < existingPartitionNames.size() && i < fileStatuses.length; i++) {
            partitionDataInfos.put(existingPartitionNames.get(i),
                    Optional.of(new HivePartitionDataInfo(fileStatuses[i].getModificationTime(), 1)));
        }
        return partitionDataInfos;
    }

    private Map<String, Optional<HivePartitionDataInfo>> getPartitionDataInfosByRemoteFiles(
            Table table, List<String> partitionNames) {
        Map<String, Optional<HivePartitionDataInfo>> partitionDataInfos = Maps.newLinkedHashMap();
        if (partitionNames.isEmpty()) {
            return partitionDataInfos;
        }

        // Object stores do not provide a stable directory mtime signal, so derive change tokens
        // from the partition's current file listing instead.
        GetRemoteFilesParams params = GetRemoteFilesParams.newBuilder()
                .setPartitionNames(partitionNames)
                .setCheckPartitionExistence(false)
                .build();
        List<RemoteFileInfo> remoteFileInfos = getRemoteFiles(table, params);
        for (int i = 0; i < partitionNames.size(); i++) {
            Optional<HivePartitionDataInfo> partitionDataInfo = Optional.empty();
            if (i < remoteFileInfos.size()) {
                List<RemoteFileDesc> remoteFileDescs = remoteFileInfos.get(i).getFiles();
                if (remoteFileDescs != null) {
                    long lastFileModifiedTime = Long.MIN_VALUE;
                    for (RemoteFileDesc remoteFileDesc : remoteFileDescs) {
                        lastFileModifiedTime = Math.max(lastFileModifiedTime, remoteFileDesc.getModificationTime());
                    }
                    partitionDataInfo = Optional.of(new HivePartitionDataInfo(lastFileModifiedTime, remoteFileDescs.size()));
                }
            }
            partitionDataInfos.put(partitionNames.get(i), partitionDataInfo);
        }
        return partitionDataInfos;
    }

    @Override
    public Statistics getTableStatistics(OptimizerContext session,
                                         Table table,
                                         Map<ColumnRefOperator, Column> columns,
                                         List<PartitionKey> partitionKeys,
                                         ScalarOperator predicate,
                                         long limit,
                                         TvrVersionRange version) {
        if (partitionKeys == null && !table.isUnPartitioned()) {
            // No partition keys for a partitioned table: the scan's kept partitions are not those of the conjuncts
            // the statistics would report, and counting every partition could list the whole table while planning
            // (StatisticsCalculator#computeHMSTableScanNode). No statistics: the caller falls back to the default.
            return null;
        }

        Statistics statistics = null;
        List<ColumnRefOperator> columnRefOperators = Lists.newArrayList(columns.keySet());
        try {
            if (session.getSessionVariable().enableHiveColumnStats()) {
                statistics = statisticsProvider.getTableStatistics(session, table, columnRefOperators, partitionKeys);
            } else {
                statistics = Statistics.builder().setOutputRowCount(Config.default_statistics_output_row_count).build();
                LOG.warn("Session variable {} is false when getting table statistics on table {}",
                        SessionVariable.ENABLE_HIVE_COLUMN_STATS, table);
            }
        } catch (Exception e) {
            LOG.warn("Failed to get table column statistics on [{}]. error : {}", table, e);
        } finally {
            statistics = statistics == null ? Statistics.builder().build() : statistics;
            Map<ColumnRefOperator, ColumnStatistic> columnStatistics = statistics.getColumnStatistics();
            if (columnStatistics.isEmpty()) {
                double outputRowNums = statistics.getOutputRowCount();
                if (session.getSessionVariable().enableHiveColumnStats()) {
                    // Column stats enabled but unavailable (e.g. exception) — estimate from type/partition info
                    statistics = statisticsProvider.createUnknownStatistics(table, columnRefOperators, partitionKeys,
                            outputRowNums);
                } else {
                    // Column stats explicitly disabled — keep UNKNOWN so the optimizer respects the intent
                    Statistics.Builder unknownBuilder = Statistics.builder().setOutputRowCount(outputRowNums);
                    columnRefOperators.forEach(c -> unknownBuilder.addColumnStatistic(c, ColumnStatistic.unknown()));
                    statistics = unknownBuilder.build();
                }
            }
        }

        Preconditions.checkState(columnRefOperators.size() == statistics.getColumnStatistics().size());
        if (session.getDumpInfo() != null) {
            for (ColumnRefOperator column : columnRefOperators) {
                session.getDumpInfo().addTableStatistics(table, column.getName(), statistics.getColumnStatistic(column));
            }
            session.getDumpInfo().getHMSTable(table.getResourceName(), table.getCatalogDBName(), table.getName())
                    .setScanRowCount(statistics.getOutputRowCount());
        }

        return statistics;
    }

    // the planning time one scan may spend counting its rows over the partition summary
    private static final long COUNT_BUDGET_MS = 500;
    // the refresh intervals a summary may be behind and still be counted over while it is refreshed
    private static final int MAX_INTERVALS_BEHIND = 6;

    /**
     * The row count of a scan of a partitioned table over its {@link HivePartitionSummary}, built and refreshed in the
     * background when queries ask for it; off by default ({@code enable_hive_partition_summary}). Null without a
     * summary that counts the scan: the other statistics sources estimate it.
     */
    @Override
    public Statistics metadataCount(ScanStatsRequest request) {
        if (!Config.enable_hive_partition_summary || !(request.table() instanceof HiveTable table) || table.isUnPartitioned()
                || request.isIncrementalRead() || request.limit() >= 0
                || (request.session() != null && !request.session().getSessionVariable().enableHiveColumnStats())
                || hmsOps.isPartitionProjected(table)) {
            return null;
        }
        String trace = "HIVE.metadataCount." + table.getCatalogTableName();
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "HIVE.metadataCount")) {
            long intervalSec = Math.max(1, Config.hive_partition_summary_refresh_interval_sec);
            long version = System.currentTimeMillis() / TimeUnit.SECONDS.toMillis(intervalSec);
            String tableKey = "hive:" + table.getUUID();
            IdentityPartitionSource source = new IdentityPartitionSource(tableKey, version,
                    SummaryLineage.versionsBehind(MAX_INTERVALS_BEHIND), "Hive table " + table.getCatalogDBName() + "."
                    + table.getCatalogTableName(), null,
                    () -> previous -> HivePartitionSummary.build(hmsOps, table, version, previous,
                            System.currentTimeMillis()));
            Statistics count = IdentityPartitionCount.countOrRequest(request, source, COUNT_BUDGET_MS, trace);
            // no partition of the summary is kept: the scan may read one added since
            if (count == null || count.getOutputRowCount() <= 1) {
                return null;
            }
            // some of the partitions were not read, and are few enough for the statistics of each to be read
            if (!count.getEstimatedConjuncts().isEmpty() && request.session() != null && request.partitionKeys() != null
                    && request.partitionKeys().size()
                    <= request.session().getSessionVariable().getHivePartitionStatsSampleSize()) {
                return null;
            }
            // the partition pruner dropped partitions by a conjunct the count could not decide: the statistics of the
            // partitions it kept are closer. Without a conjunct on a partition column none was pruned: the scan has
            // fewer partitions only as its cached partition names are older than the summary.
            ConnectorMetadataSummary summary = ConnectorMetadataSummaryStore.get().kept(tableKey);
            if (count.getAppliedConjuncts().isEmpty() && request.partitionKeys() != null && summary != null
                    && summary.identityPartitions() != null
                    && hasPartitionConjunct(request)
                    && request.partitionKeys().size() < summary.partitionCount()
                    + summary.identityPartitions().unreadPartitions()) {
                return null;
            }
            return count;
        } catch (RuntimeException e) {
            LOG.warn("Failed to count Hive rows from the partition summary; using the other statistics sources", e);
            return null;
        }
    }

    private static boolean hasPartitionConjunct(ScanStatsRequest request) {
        List<String> partitionColumns = request.table().getPartitionColumnNames();
        return request.predicate() != null && request.predicate().getColumnRefs().stream()
                .anyMatch(ref -> partitionColumns.contains(ref.getName()));
    }

    // Partitions added since ANALYZE read from the metastore on the planning thread at most.
    static final int MAX_PARTITIONS_ADDED_SINCE_ANALYZE = 100;
    // Analyzed partitions a table may have for its partition names to be listed on the planning thread: a pruned
    // scan lists only the names its partition values select, and this lists them all.
    static final int MAX_ANALYZED_PARTITIONS = 1000;

    // Hive keeps no history, so only partitions added since ANALYZE are told apart: the partitions it did not see,
    // when the metastore created every one of them after it, add the rows their statistics record. Writes to a
    // partition ANALYZE saw cannot be told (its modification time also moves for writes that do not change it, and
    // stays still for files written past the metastore), so the table is never reported unchanged: with no partition
    // added, or a partition dropped since, an older partition it did not see, or a new one without a row count, the
    // changes are unknown. The partition names are listed only for a table with at most MAX_ANALYZED_PARTITIONS
    // analyzed partitions, and only up to MAX_PARTITIONS_ADDED_SINCE_ANALYZE new partitions are read.
    @Override
    public TableChangesSince getChangesSinceAnalyze(Table table, TvrVersionRange version, long analyzedAtMillis,
                                                    long[] analyzedPartitionNameHashes) {
        if (analyzedPartitionNameHashes == null || !(table instanceof HiveTable) || table.isUnPartitioned()
                || analyzedPartitionNameHashes.length > MAX_ANALYZED_PARTITIONS) {
            return TableChangesSince.UNKNOWN;
        }
        try {
            Set<Long> analyzed = new HashSet<>();
            for (long hash : analyzedPartitionNameHashes) {
                analyzed.add(hash);
            }
            Set<Long> present = new HashSet<>();
            List<String> added = new ArrayList<>();
            for (String name : hmsOps.getPartitionKeys(table.getCatalogDBName(), table.getCatalogTableName())) {
                // ANALYZE names a NULL partition value NULL and hashes a long name
                // (ExternalFullStatisticsCollectJob.partitionNameKey); the metastore is still read by its own name
                long hash = ConnectorPartitionSummary.hashPartitionName(
                        ExternalFullStatisticsCollectJob.partitionNameKey(table, name));
                present.add(hash);
                if (!analyzed.contains(hash)) {
                    added.add(name);
                }
            }
            if (!present.containsAll(analyzed)) {
                return TableChangesSince.UNKNOWN;
            }
            // with no partition added nothing is told; with too many the metastore is not read on the planning thread
            if (added.isEmpty() || added.size() > MAX_PARTITIONS_ADDED_SINCE_ANALYZE) {
                return TableChangesSince.UNKNOWN;
            }
            Map<String, Partition> partitions = hmsOps.getPartitionByNames(table, added);
            long rows = 0;
            for (String name : added) {
                Partition partition = partitions.get(name);
                if (partition == null || partition.getCreateTime() <= 0
                        || partition.getCreateTime() * 1000 <= analyzedAtMillis) {
                    return TableChangesSince.UNKNOWN;
                }
                // the row count the partition's own parameters record; its column statistics are not needed
                long partitionRows = partition.getParameters() == null ? -1
                        : HiveMetastoreApiConverter.toHiveCommonStats(partition.getParameters()).getRowNums();
                // 0 is also what the metastore keeps for a partition added empty and filled past it
                if (partitionRows <= 0) {
                    return TableChangesSince.UNKNOWN;
                }
                rows += partitionRows;
            }
            return TableChangesSince.appended(rows);
        } catch (Exception e) {
            LOG.debug("Failed to read the changes of {} since ANALYZE", table.getName(), e);
            return TableChangesSince.UNKNOWN;
        }
    }

    @Override
    public void refreshTable(String srDbName, Table table, List<String> partitionNames, boolean onlyCachedPartitions) {
        if (partitionNames != null && partitionNames.size() > 0) {
            cacheUpdateProcessor.ifPresent(processor -> processor.refreshPartition(table, partitionNames));
        } else {
            cacheUpdateProcessor.ifPresent(processor -> processor.refreshTable(srDbName, table, onlyCachedPartitions));
        }
    }

    /**
     * Drops this table from both cache levels instead of reloading it: the table, its partition names, partitions,
     * statistics and file lists. What planning then reads -- the partition names, the partitions left after
     * pruning, the files of the partitions it scans -- is loaded from the source on demand, which is as fresh as a
     * full refresh but costs only what the query reads.
     */
    @Override
    public void invalidateTableForRead(String srDbName, Table table) {
        if (!table.isHMSTable()) {
            refreshTable(srDbName, table, new ArrayList<>(), false);
            return;
        }
        hmsOps.invalidateTable(table.getCatalogDBName(), table.getCatalogTableName());
        cacheUpdateProcessor.ifPresent(processor -> processor.invalidateTableForRead(table));
    }

    @Override
    public void invalidateCachedTable(String dbName, String tableName) {
        cacheUpdateProcessor.ifPresent(processor -> processor.invalidateCachedTable(dbName, tableName));
    }

    @Override
    public void invalidateCachedDatabase(String dbName) {
        cacheUpdateProcessor.ifPresent(processor -> processor.invalidateCachedDatabase(dbName));
    }

    @Override
    public void finishSink(String dbName, String tableName, List<TSinkCommitInfo> commitInfos, String branch) {
        if (commitInfos.isEmpty()) {
            LOG.warn("No commit info on {}.{} after hive sink", dbName, tableName);
            return;
        }
        HiveTable table = (HiveTable) getTable(new ConnectContext(), dbName, tableName);
        List<String> partitionColumnNames = table.getPartitionColumnNames();
        String stagingDir = commitInfos.get(0).getStaging_dir();
        boolean isOverwrite = commitInfos.get(0).isIs_overwrite();

        List<PartitionUpdate> partitionUpdates = commitInfos.stream()
                .map(TSinkCommitInfo::getHive_file_info)
                .map(fileInfo -> PartitionUpdate.get(fileInfo, stagingDir, table.getTableLocation(), partitionColumnNames))
                .collect(Collectors.collectingAndThen(Collectors.toList(), PartitionUpdate::merge));

        List<String> partitionColNames = table.getPartitionColumnNames();
        for (PartitionUpdate partitionUpdate : partitionUpdates) {
            PartitionUpdate.UpdateMode mode;
            if (table.isUnPartitioned()) {
                mode = isOverwrite ? UpdateMode.OVERWRITE : UpdateMode.APPEND;
                partitionUpdate.setUpdateMode(mode);
                break;
            } else {
                List<String> partitionValues = toPartitionValues(partitionUpdate.getName());
                Preconditions.checkState(partitionColNames.size() == partitionValues.size(),
                        "Partition columns names size doesn't equal partition values size. %s vs %s",
                        partitionColNames.size(), partitionValues.size());
                if (hmsOps.partitionExists(table, partitionValues)) {
                    mode = isOverwrite ? UpdateMode.OVERWRITE : UpdateMode.APPEND;
                } else {
                    mode = PartitionUpdate.UpdateMode.NEW;
                }
                partitionUpdate.setUpdateMode(mode);
            }
        }

        HiveCommitter committer = new HiveCommitter(
                hmsOps, fileOps, updateExecutor, table, new Path(stagingDir));
        String writeType = isOverwrite ? "overwrite" : "insert";
        long startMs = System.currentTimeMillis();
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "HIVE.SINK.commit")) {
            try {
                committer.commit(partitionUpdates);
            } catch (RuntimeException e) {
                if (!committer.isCommitted()) {
                    throw e;
                }
                // The change is published: failing the statement now would make the caller abort the sink and
                // delete files the table already references.
                LOG.warn("Hive sink on {}.{} committed, but the cleanup after the commit failed",
                        dbName, tableName, e);
            } finally {
                // Also when the cleanup after the commit fails: the change is published by then
                if (committer.isCommitted()) {
                    notifyOthersFeTableChanged(table, committer.getPartitionNamesToRefresh(partitionUpdates));
                }
            }
            long totalRows = partitionUpdates.stream().mapToLong(PartitionUpdate::getRowCount).sum();
            long totalBytes = partitionUpdates.stream().mapToLong(PartitionUpdate::getTotalSizeInBytes).sum();
            long totalFiles = partitionUpdates.stream().mapToLong(PartitionUpdate::getFileCount).sum();
            ConnectorMetricsMgr.increaseWriteTotalSuccess(ConnectorMetricsMgr.CONNECTOR_HIVE, writeType);
            ConnectorMetricsMgr.increaseWriteRows(ConnectorMetricsMgr.CONNECTOR_HIVE, totalRows, writeType);
            ConnectorMetricsMgr.increaseWriteBytes(ConnectorMetricsMgr.CONNECTOR_HIVE, totalBytes, writeType);
            ConnectorMetricsMgr.increaseWriteFiles(ConnectorMetricsMgr.CONNECTOR_HIVE, totalFiles, writeType);
        } catch (Exception e) {
            // Write failure metrics are recorded centrally in StmtExecutor.recordExternalSinkFailure(),
            // which covers both commit-time failures and BE-level write failures.
            throw e;
        } finally {
            ConnectorMetricsMgr.increaseWriteDurationMs(ConnectorMetricsMgr.CONNECTOR_HIVE,
                    System.currentTimeMillis() - startMs, writeType);
        }
    }

    @Override
    public void abortSink(String dbName, String tableName, List<TSinkCommitInfo> commitInfos) {
        if (commitInfos == null || commitInfos.isEmpty()) {
            return;
        }
        boolean hasHiveSinkInfo = commitInfos.stream().anyMatch(TSinkCommitInfo::isSetHive_file_info);
        if (!hasHiveSinkInfo) {
            return;
        }

        for (TSinkCommitInfo sinkCommitInfo : commitInfos) {
            if (sinkCommitInfo.isSetHive_file_info()) {
                THiveFileInfo hiveFileInfo = sinkCommitInfo.getHive_file_info();
                fileOps.deleteIfExists(new Path(hiveFileInfo.getPartition_path(), hiveFileInfo.getFile_name()), false);
            }
        }
    }

    @Override
    public void clear() {
        hmsOps.invalidateAll();
        fileOps.invalidateAll();
    }

    @Override
    public CloudConfiguration getCloudConfiguration() {
        return hdfsEnvironment.getCloudConfiguration();
    }

    @Override
    public ShowResultSet alterTable(ConnectContext context, AlterTableStmt stmt) throws StarRocksException {
        // (FIXME) add this api just for tests of external table
        List<AlterClause> alterClauses = stmt.getAlterClauseList();
        for (AlterClause alterClause : alterClauses) {
            if (alterClause instanceof AddPartitionClause) {
                addPartition(context, stmt, alterClause);
            } else {
                throw new StarRocksConnectorException("This connector doesn't support alter table type: %s",
                        alterClause.getClass().getSimpleName());
            }
        }
        return null;
    }

    private void addPartition(ConnectContext context, AlterTableStmt stmt, AlterClause alterClause) {
        HiveTable table = (HiveTable) getTable(context, stmt.getDbName(), stmt.getTableName());
        AddPartitionClause addPartitionClause = (AddPartitionClause) alterClause;
        List<String> partitionColumns = table.getPartitionColumnNames();
        // now do not support to specify location of hive partition in add partition
        if (!(addPartitionClause.getPartitionDesc() instanceof SingleItemListPartitionDesc)) {
            return;
        }
        SingleItemListPartitionDesc partitionDesc = (SingleItemListPartitionDesc) addPartitionClause.getPartitionDesc();
        String tablePath = table.getTableLocation();
        String partitionString = partitionColumns.get(0) + "=" + partitionDesc.getValues().get(0);
        String partitionPath = tablePath + "/" + partitionString;
        HivePartition hivePartition = HivePartition.builder()
                .setDatabaseName(table.getCatalogDBName())
                .setTableName(table.getCatalogTableName())
                .setColumns(table.getDataColumnNames().stream()
                        .map(table::getColumn)
                        .collect(Collectors.toList()))
                .setValues(partitionDesc.getValues())
                .setParameters(ImmutableMap.<String, String>builder()
                        .put("starrocks_version", Version.STARROCKS_VERSION + "-" + Version.STARROCKS_COMMIT_HASH)
                        .put(STARROCKS_QUERY_ID, ConnectContext.get().getQueryId().toString())
                        .buildOrThrow())
                .setSerDeParameters(ImmutableMap.<String, String>builder()
                        .putAll(table.getSerdeProperties())
                        .buildOrThrow())
                .setStorageFormat(table.getStorageFormat())
                .setLocation(partitionPath)
                .build();
        HivePartitionWithStats partitionWithStats =
                new HivePartitionWithStats(partitionString, hivePartition, HivePartitionStats.empty());
        hmsOps.addPartitions(table.getCatalogDBName(), table.getCatalogTableName(), Lists.newArrayList(partitionWithStats));
        // Otherwise the other FEs keep the cached partition list without the new partition
        notifyOthersFeTableChanged(table);
    }

    public static boolean useMetadataCache() {
        if (ConnectContext.get() == null) {
            return true;
        }

        if (ConnectContext.get().getUseConnectorMetadataCache().isEmpty()) {
            return true;
        }

        return ConnectContext.get().getUseConnectorMetadataCache().get();
    }
}
