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

package com.starrocks.connector.unified;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.MvId;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.Table;
import com.starrocks.common.AlreadyExistsException;
import com.starrocks.common.DdlException;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.Pair;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.tvr.TvrTableDeltaTrait;
import com.starrocks.common.tvr.TvrTableSnapshot;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.ConnectorMetadataRequestContext;
import com.starrocks.connector.ConnectorTableVersion;
import com.starrocks.connector.DelegatingConnectorMetadata;
import com.starrocks.connector.GetRemoteFilesParams;
import com.starrocks.connector.PartitionInfo;
import com.starrocks.connector.RemoteFileInfo;
import com.starrocks.connector.RemoteFileInfoSource;
import com.starrocks.connector.SerializedMetaSpec;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.hive.HiveMetadata;
import com.starrocks.connector.kudu.KuduSupport;
import com.starrocks.connector.metadata.MetadataTableName;
import com.starrocks.connector.metadata.MetadataTableType;
import com.starrocks.connector.paimon.PaimonUtils;
import com.starrocks.connector.statistics.TableChangesSince;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.ShowResultSet;
import com.starrocks.sql.ast.AlterTableStmt;
import com.starrocks.sql.ast.CreateTableLikeStmt;
import com.starrocks.sql.ast.CreateTableStmt;
import com.starrocks.sql.ast.DropTableStmt;
import com.starrocks.sql.ast.TruncateTableStmt;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsPlan;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsRequest;
import com.starrocks.thrift.TSinkCommitInfo;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static com.starrocks.catalog.Table.TableType.DELTALAKE;
import static com.starrocks.catalog.Table.TableType.HIVE;
import static com.starrocks.catalog.Table.TableType.HUDI;
import static com.starrocks.catalog.Table.TableType.ICEBERG;
import static com.starrocks.catalog.Table.TableType.KUDU;
import static com.starrocks.catalog.Table.TableType.PAIMON;
import static java.util.Objects.requireNonNull;

public class UnifiedMetadata implements ConnectorMetadata, DelegatingConnectorMetadata {
    public static final String ICEBERG_TABLE_TYPE_NAME = "table_type";
    public static final String ICEBERG_TABLE_TYPE_VALUE = "iceberg";
    public static final String SPARK_TABLE_PROVIDER_KEY = "spark.sql.sources.provider";
    public static final String DELTA_LAKE_PROVIDER = "delta";
    public static final String PAIMON_STORAGE_HANDLER_KEY = "storage_handler";
    public static final String PAIMON_STORAGE_HANDLER_VALUE = "org.apache.paimon.hive.PaimonStorageHandler";

    public static boolean isIcebergTable(Map<String, String> properties) {
        return ICEBERG_TABLE_TYPE_VALUE.equalsIgnoreCase(properties.get(ICEBERG_TABLE_TYPE_NAME));
    }

    public static boolean isDeltaLakeTable(Map<String, String> properties) {
        return DELTA_LAKE_PROVIDER.equalsIgnoreCase(properties.get(SPARK_TABLE_PROVIDER_KEY));
    }

    public static boolean isPaimonTable(Map<String, String> properties) {
        return PAIMON_STORAGE_HANDLER_VALUE.equalsIgnoreCase(properties.get(PAIMON_STORAGE_HANDLER_KEY));
    }

    private final Map<Table.TableType, ConnectorMetadata> metadataMap;
    private final HiveMetadata hiveMetadata; // used to determine table type

    public UnifiedMetadata(Map<Table.TableType, ConnectorMetadata> metadataMap) {
        requireNonNull(metadataMap, "metadataMap is null");
        checkArgument(metadataMap.containsKey(HIVE), "metadataMap does not have hive metadata");
        this.metadataMap = metadataMap;
        this.hiveMetadata = (HiveMetadata) metadataMap.get(HIVE);
    }

    private Table.TableType getTableType(String dbName, String tblName) {
        Table table = hiveMetadata.getTable(new ConnectContext(), dbName, tblName);
        if (table == null || table.isHiveView()) {
            return HIVE; // use hive metadata by default
        }
        if (table.isHudiTable()) {
            return HUDI;
        }
        if (isIcebergTable(table.getProperties())) {
            return ICEBERG;
        }
        if (isDeltaLakeTable(table.getProperties())) {
            return DELTALAKE;
        }
        if (isPaimonTable(table.getProperties())) {
            return PAIMON;
        }
        if (table.isKuduTable()) {
            return KUDU;
        }
        return HIVE;
    }

    /**
     * Routes a {@code base$suffix} read. The suffix is claimed only when the format of the base table
     * recognizes it: on Paimon bases, native system tables go to the Paimon connector and the global index
     * relation goes to the metadata table factory; on Iceberg bases, StarRocks metadata tables go to the
     * metadata table factory. Anything else, including a physical table whose name merely looks like one
     * of these, is looked up by its full HMS name.
     */
    public ConnectorMetadata resolveTableForRead(String dbName, String fullName, ConnectorMetadata tableMetadata) {
        if (fullName.indexOf('$') < 1) {
            return this;
        }
        MetadataTableName metadataName = MetadataTableName.isMetadataTable(fullName) ? MetadataTableName.from(fullName) : null;
        boolean globalIndex = metadataName != null && metadataName.getTableType() == MetadataTableType.PAIMON_GLOBAL_INDEX;

        // When both parses succeed they agree on the base, since a branch-qualified Paimon name is not a
        // valid metadata table name.
        String paimonBase = PaimonUtils.systemTableBaseName(dbName, fullName);
        String baseName = paimonBase != null ? paimonBase : metadataName != null ? metadataName.getTableName() : null;
        if (baseName == null) {
            return this;
        }
        Table.TableType baseType = getBaseTableType(dbName, baseName);
        if (baseType == PAIMON && globalIndex && tableMetadata != null) {
            return tableMetadata;
        }
        if (baseType == PAIMON && paimonBase != null) {
            return metadataOfType(PAIMON);
        }
        if (baseType == ICEBERG && metadataName != null && !globalIndex && tableMetadata != null) {
            return tableMetadata;
        }
        return this;
    }

    /** Returns null when the base cannot be read, since the full name may still be a physical table. */
    private Table.TableType getBaseTableType(String dbName, String baseName) {
        try {
            return getTableType(dbName, baseName);
        } catch (StarRocksConnectorException e) {
            return null;
        }
    }

    private Table.TableType getTableType(Table table) {
        return table.getType();
    }

    private ConnectorMetadata metadataOfTable(String dbName, String tblName) {
        return metadataOfType(getTableType(dbName, tblName));
    }

    private ConnectorMetadata metadataOfTable(Table table) {
        Table.TableType type = getTableType(table);
        if (table.isHiveView()) {
            type = HIVE;
        }
        return metadataOfType(type);
    }

    // Not every table type has an entry in metadataMap: PAIMON is only registered when the catalog was
    // created with "paimon.catalog.warehouse", while the table type is inferred from the metastore
    // properties alone. KUDU requires the client in the runtime package. Every caller dereferences
    // the result right away, so report the missing
    // connector here instead of letting it surface as a NullPointerException.
    private ConnectorMetadata metadataOfType(Table.TableType type) {
        ConnectorMetadata metadata = metadataMap.get(type);
        if (metadata == null) {
            if (type == KUDU) {
                throw new StarRocksConnectorException(KuduSupport.UNAVAILABLE_MESSAGE);
            }
            throw new StarRocksConnectorException("Table type %s is not available in this unified catalog, " +
                    "the corresponding connector is not configured", type);
        }
        return metadata;
    }

    @Override
    public Table.TableType getTableType() {
        return HIVE;
    }

    @Override
    public TvrTableSnapshot getCurrentTvrSnapshot(String dbName, Table table) {
        ConnectorMetadata metadata = metadataOfTable(table);
        return metadata.getCurrentTvrSnapshot(dbName, table);
    }

    @Override
    public TvrTableSnapshot acquireTvrSnapshot(String dbName, Table table, MvId mvId) {
        ConnectorMetadata metadata = metadataOfTable(table);
        return metadata.acquireTvrSnapshot(dbName, table, mvId);
    }

    @Override
    public List<TvrTableDeltaTrait> listTableDeltaTraits(String dbName, Table table,
                                                         TvrTableSnapshot fromSnapshotExclusive,
                                                         TvrTableSnapshot toSnapshotInclusive) {
        ConnectorMetadata metadata = metadataOfTable(table);
        return metadata.listTableDeltaTraits(dbName, table, fromSnapshotExclusive, toSnapshotInclusive);
    }

    @Override
    public TvrVersionRange getTableVersionRange(String dbName, Table table,
                                                Optional<ConnectorTableVersion> startVersion,
                                                Optional<ConnectorTableVersion> endVersion) {
        ConnectorMetadata metadata = metadataOfTable(table);
        return metadata.getTableVersionRange(dbName, table, startVersion, endVersion);
    }

    @Override
    public Optional<Long> getVersionCommitTimeMillis(String dbName, Table table, long version) {
        ConnectorMetadata metadata = metadataOfTable(table);
        return metadata.getVersionCommitTimeMillis(dbName, table, version);
    }

    @Override
    public List<String> listDbNames(ConnectContext context) {
        return hiveMetadata.listDbNames(context);
    }

    @Override
    public List<String> listTableNames(ConnectContext context, String dbName) {
        return hiveMetadata.listTableNames(context, dbName);
    }

    @Override
    public List<String> listPartitionNames(String databaseName, String tableName,
                                           ConnectorMetadataRequestContext requestContext) {
        ConnectorMetadata metadata = metadataOfTable(databaseName, tableName);
        return metadata.listPartitionNames(databaseName, tableName, requestContext);
    }

    @Override
    public List<String> listPartitionNamesByValue(String databaseName, String tableName,
                                                  List<Optional<String>> partitionValues) {
        ConnectorMetadata metadata = metadataOfTable(databaseName, tableName);
        return metadata.listPartitionNamesByValue(databaseName, tableName, partitionValues);
    }

    @Override
    public Optional<List<String>> listPartitionNamesByFilter(String databaseName, String tableName, String filter) {
        ConnectorMetadata metadata = metadataOfTable(databaseName, tableName);
        return metadata.listPartitionNamesByFilter(databaseName, tableName, filter);
    }

    @Override
    public Table getTable(ConnectContext context, String dbName, String tblName) {
        ConnectorMetadata metadata = metadataOfTable(dbName, tblName);
        return metadata.getTable(context, dbName, tblName);
    }

    @Override
    public boolean tableExists(ConnectContext context, String dbName, String tblName) {
        return hiveMetadata.tableExists(context, dbName, tblName);
    }

    @Override
    public List<RemoteFileInfo> getRemoteFiles(Table table, GetRemoteFilesParams params) {
        ConnectorMetadata metadata = metadataOfTable(table);
        return metadata.getRemoteFiles(table, params);
    }

    @Override
    public RemoteFileInfoSource getRemoteFilesAsync(Table table, GetRemoteFilesParams params) {
        ConnectorMetadata metadata = metadataOfTable(table);
        return metadata.getRemoteFilesAsync(table, params);
    }

    @Override
    public SerializedMetaSpec getSerializedMetaSpec(String dbName, String tableName,
                                                    long snapshotId, String serializedPredicate, MetadataTableType type) {
        ConnectorMetadata metadata = metadataOfTable(dbName, tableName);
        return metadata.getSerializedMetaSpec(dbName, tableName, snapshotId, serializedPredicate, type);
    }

    @Override
    public ConnectorMetadata delegateFor(Table table) {
        return metadataOfTable(table);
    }

    @Override
    public Set<DeleteFile> getDeleteFiles(IcebergTable table, Long snapshotId, ScalarOperator predicate,
                                          FileContent content) {
        return metadataOfTable(table).getDeleteFiles(table, snapshotId, predicate, content);
    }

    @Override
    public List<PartitionInfo> getPartitions(Table table, List<String> partitionNames) {
        ConnectorMetadata metadata = metadataOfTable(table);
        return metadata.getPartitions(table, partitionNames);
    }

    @Override
    public Set<DeleteFile> getDeleteFiles(IcebergTable icebergTable, Long snapshotId,
                                          ScalarOperator predicate, FileContent fileContent) {
        ConnectorMetadata metadata = metadataOfTable(icebergTable);
        return metadata.getDeleteFiles(icebergTable, snapshotId, predicate, fileContent);
    }

    @Override
    public Statistics getTableStatistics(OptimizerContext session, Table table, Map<ColumnRefOperator, Column> columns,
                                         List<PartitionKey> partitionKeys, ScalarOperator predicate, long limit,
                                         TvrVersionRange version) {
        ConnectorMetadata metadata = metadataOfTable(table);
        return metadata.getTableStatistics(session, table, columns, partitionKeys, predicate, limit, version);
    }

    @Override
    public ScanStatsPlan planFileStatistics(ScanStatsRequest request) {
        return metadataOfTable(request.table()).planFileStatistics(request);
    }

    @Override
    public Statistics metadataCount(ScanStatsRequest request) {
        return metadataOfTable(request.table()).metadataCount(request);
    }

    @Override
    public long fileStatisticsBudgetMs(Table table) {
        return metadataOfTable(table).fileStatisticsBudgetMs(table);
    }

    @Override
    public boolean analyzedStatisticsDescribe(Table table, TvrVersionRange version) {
        // A metadata table (t$files) belongs to no connector of metadataMap and has no ANALYZE statistics.
        if (table.isMetadataTable()) {
            return false;
        }
        return metadataOfTable(table).analyzedStatisticsDescribe(table, version);
    }

    @Override
    public Map<String, Pair<Double, Double>> getPartitionSourceColumnRanges(Table table, TvrVersionRange version) {
        return metadataOfTable(table).getPartitionSourceColumnRanges(table, version);
    }

    @Override
    public TableChangesSince getChangesSinceAnalyze(Table table, TvrVersionRange version, long analyzedAtMillis) {
        return metadataOfTable(table).getChangesSinceAnalyze(table, version, analyzedAtMillis);
    }

    @Override
    public TableChangesSince getChangesSinceAnalyze(Table table, TvrVersionRange version, long analyzedAtMillis,
                                                    long[] analyzedPartitionNameHashes) {
        return metadataOfTable(table).getChangesSinceAnalyze(table, version, analyzedAtMillis,
                analyzedPartitionNameHashes);
    }

    @Override
    public void clear() {
        metadataMap.forEach((k, v) -> v.clear());
    }

    @Override
    public void refreshTable(String srDbName, Table table, List<String> partitionNames, boolean onlyCachedPartitions) {
        ConnectorMetadata metadata = metadataOfTable(table);
        metadata.refreshTable(srDbName, table, partitionNames, onlyCachedPartitions);
    }

    @Override
    public void invalidateTableForRead(String srDbName, Table table) {
        metadataOfTable(table).invalidateTableForRead(srDbName, table);
    }

    // The table type is unknown without loading the table, and invalidating does no I/O, so ask every connector.
    @Override
    public void invalidateCachedTable(String dbName, String tableName) {
        metadataMap.values().forEach(metadata -> metadata.invalidateCachedTable(dbName, tableName));
    }

    @Override
    public boolean dbExists(ConnectContext context, String dbName) {
        return hiveMetadata.dbExists(context, dbName);
    }

    @Override
    public void createDb(ConnectContext context, String dbName, Map<String, String> properties)
            throws DdlException, AlreadyExistsException {
        hiveMetadata.createDb(context, dbName, properties);
    }

    @Override
    public void dropDb(ConnectContext context, String dbName, boolean isForceDrop) throws DdlException, MetaNotFoundException {
        hiveMetadata.dropDb(context, dbName, isForceDrop);
    }

    @Override
    public Database getDb(ConnectContext context, String name) {
        return hiveMetadata.getDb(context, name);
    }

    @Override
    public boolean createTable(ConnectContext context, CreateTableStmt stmt) throws DdlException {
        requireNonNull(stmt.getEngineName(), "engine name is null");
        Table.TableType type = Table.TableType.deserialize(stmt.getEngineName().toUpperCase());
        return metadataMap.get(type).createTable(context, stmt);
    }

    // Routed like CREATE TABLE, by the engine of the statement the source table's DDL was replayed into.
    @Override
    public void createTableLike(CreateTableLikeStmt stmt) throws DdlException {
        CreateTableStmt createTableStmt = stmt.getCreateTableStmt();
        requireNonNull(createTableStmt.getEngineName(), "engine name is null");
        Table.TableType type = Table.TableType.deserialize(createTableStmt.getEngineName().toUpperCase());
        ConnectorMetadata metadata = metadataMap.get(type);
        if (metadata == null) {
            throw new StarRocksConnectorException("Unified catalog doesn't support create table like with engine %s",
                    createTableStmt.getEngineName());
        }
        metadata.createTableLike(stmt);
    }

    @Override
    public void dropTable(ConnectContext context, DropTableStmt stmt) throws DdlException {
        ConnectorMetadata metadata = metadataOfTable(stmt.getDbName(), stmt.getTableName());
        metadata.dropTable(context, stmt);
    }

    @Override
    public ShowResultSet alterTable(ConnectContext context, AlterTableStmt stmt) throws StarRocksException {
        ConnectorMetadata metadata = metadataOfTable(stmt.getDbName(), stmt.getTableName());
        return metadata.alterTable(context, stmt);
    }

    @Override
    public void truncateTable(TruncateTableStmt truncateTableStmt, ConnectContext context) throws DdlException {
        ConnectorMetadata metadata = metadataOfTable(truncateTableStmt.getDbName(), truncateTableStmt.getTblName());
        metadata.truncateTable(truncateTableStmt, context);
    }

    @Override
    public void finishSink(String dbName, String table, List<TSinkCommitInfo> commitInfos, String branch) {
        ConnectorMetadata metadata = metadataOfTable(dbName, table);
        metadata.finishSink(dbName, table, commitInfos, branch);
    }

    @Override
    public void finishSink(String dbName, String table, List<TSinkCommitInfo> commitInfos, String branch, Object extra) {
        ConnectorMetadata metadata = metadataOfTable(dbName, table);
        metadata.finishSink(dbName, table, commitInfos, branch, extra);
    }

    @Override
    public void finishSink(String dbName, String table, List<TSinkCommitInfo> commitInfos, String branch, Object extra,
                           ConnectContext context) {
        ConnectorMetadata metadata = metadataOfTable(dbName, table);
        metadata.finishSink(dbName, table, commitInfos, branch, extra, context);
    }

    @Override
    public void abortSink(String dbName, String table, List<TSinkCommitInfo> commitInfos) {
        ConnectorMetadata metadata = metadataOfTable(dbName, table);
        metadata.abortSink(dbName, table, commitInfos);
    }

    @Override
    public void abortSink(String dbName, String table, List<TSinkCommitInfo> commitInfos, Object extra,
                          ConnectContext context) {
        ConnectorMetadata metadata = metadataOfTable(dbName, table);
        metadata.abortSink(dbName, table, commitInfos, extra, context);
    }

    @Override
    public void abortSink(Table table, String dbName, String tableName, List<TSinkCommitInfo> commitInfos) {
        metadataOfTable(table).abortSink(table, dbName, tableName, commitInfos);
    }

    @Override
    public CloudConfiguration getCloudConfiguration() {
        return hiveMetadata.getCloudConfiguration();
    }
}
