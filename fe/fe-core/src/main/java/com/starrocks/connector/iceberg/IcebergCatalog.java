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

package com.starrocks.connector.iceberg;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.connector.ConnectorMetadataRequestContext;
import com.starrocks.connector.ConnectorViewDefinition;
import com.starrocks.connector.PartitionUtil;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.memory.MemoryTrackable;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.AlterViewStmt;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionsTable;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.StarRocksIcebergTableScan;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.RESTException;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.util.StructProjection;
import org.apache.iceberg.view.SQLViewRepresentation;
import org.apache.iceberg.view.View;
import org.apache.iceberg.view.ViewBuilder;
import org.apache.iceberg.view.ViewRepresentation;
import org.apache.iceberg.view.ViewVersion;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;

import static com.google.common.base.Preconditions.checkArgument;
import static com.starrocks.catalog.IcebergView.STARROCKS_DIALECT;
import static com.starrocks.connector.iceberg.IcebergApiConverter.buildViewProperties;
import static com.starrocks.connector.iceberg.IcebergApiConverter.convertDbNameToNamespace;
import static com.starrocks.connector.iceberg.IcebergMetadata.LOCATION_PROPERTY;
import static org.apache.iceberg.StarRocksIcebergTableScan.newTableScanContext;

public interface IcebergCatalog extends MemoryTrackable {
    Logger DEFAULT_LOGGER = LogManager.getLogger(IcebergCatalog.class);
    String EMPTY_PARTITION_NAME = "";
    // Iceberg PARTITIONS metadata table column offsets.
    // Partitioned table schema:
    //   partition(0), spec_id(1), record_count(2), file_count(3), total_data_file_size_in_bytes(4),
    //   position_delete_record_count(5), position_delete_file_count(6),
    //   equality_delete_record_count(7), equality_delete_file_count(8),
    //   last_updated_at(9), last_updated_snapshot_id(10)
    int UNPARTITIONED_LAST_UPDATED_AT_COLUMN_INDEX = 7;
    int PARTITION_DATA_COLUMN_INDEX = 0;
    int SPEC_ID_COLUMN_INDEX = 1;
    int PARTITION_LAST_UPDATED_AT_COLUMN_INDEX = 9;
    int PARTITION_LAST_UPDATED_SNAPSHOT_ID_COLUMN_INDEX = 10;
    int PARTITION_RECORD_COUNT_COLUMN_INDEX = 2;
    int PARTITION_FILE_COUNT_COLUMN_INDEX = 3;
    int PARTITION_TOTAL_DATA_FILE_SIZE_COLUMN_INDEX = 4;
    int PARTITION_POSITION_DELETE_RECORD_COUNT_COLUMN_INDEX = 5;
    int PARTITION_POSITION_DELETE_FILE_COUNT_COLUMN_INDEX = 6;
    int PARTITION_EQUALITY_DELETE_RECORD_COUNT_COLUMN_INDEX = 7;
    int PARTITION_EQUALITY_DELETE_FILE_COUNT_COLUMN_INDEX = 8;
    // Unpartitioned table schema:
    //   record_count(0), file_count(1), total_data_file_size_in_bytes(2),
    //   position_delete_record_count(3), position_delete_file_count(4),
    //   equality_delete_record_count(5), equality_delete_file_count(6),
    //   last_updated_at(7), last_updated_snapshot_id(8)
    int UNPARTITIONED_RECORD_COUNT_COLUMN_INDEX = 0;
    int UNPARTITIONED_FILE_COUNT_COLUMN_INDEX = 1;
    int UNPARTITIONED_TOTAL_DATA_FILE_SIZE_COLUMN_INDEX = 2;
    int UNPARTITIONED_POSITION_DELETE_RECORD_COUNT_COLUMN_INDEX = 3;
    int UNPARTITIONED_POSITION_DELETE_FILE_COUNT_COLUMN_INDEX = 4;
    int UNPARTITIONED_EQUALITY_DELETE_RECORD_COUNT_COLUMN_INDEX = 5;
    int UNPARTITIONED_EQUALITY_DELETE_FILE_COUNT_COLUMN_INDEX = 6;

    default Logger getLogger() {
        return DEFAULT_LOGGER;
    }

    IcebergCatalogType getIcebergCatalogType();

    List<String> listAllDatabases(ConnectContext context);

    default void createDB(ConnectContext context, String dbName, Map<String, String> properties) {
    }

    default void dropDB(ConnectContext context, String dbName) throws MetaNotFoundException {
    }

    Database getDB(ConnectContext context, String dbName);

    List<String> listTables(ConnectContext context, String dbName);

    default boolean createTable(ConnectContext context,
                                String dbName,
                                String tableName,
                                Schema schema,
                                PartitionSpec partitionSpec,
                                String location,
                                SortOrder sortOrder,
                                Map<String, String> properties) {
        return false;
    }

    default boolean dropTable(ConnectContext context, String dbName, String tableName, boolean purge) {
        throw new StarRocksConnectorException("This catalog doesn't support dropping tables");
    }

    void renameTable(ConnectContext context, String dbName, String tblName, String newTblName) throws StarRocksConnectorException;

    Table getTable(ConnectContext context, String dbName, String tableName) throws StarRocksConnectorException;

    /**
     * The table as the catalog serves it now, never from a table cache: for a caller that needs what the
     * catalog vends at this moment, such as a running scan whose vended credentials are about to expire.
     */
    default Table getTableUncached(ConnectContext context, String dbName, String tableName)
            throws StarRocksConnectorException {
        return getTable(context, dbName, tableName);
    }

    /**
     * When {@code table}, as getTable returned it, was loaded from the catalog, or empty if unknown. Without a
     * table cache it was loaded for the query being planned, at about {@code nowMs}.
     */
    default OptionalLong tableLoadedAtMs(ConnectContext context, String dbName, String tableName, Table table,
                                         long nowMs) {
        return OptionalLong.of(nowMs);
    }

    default boolean tableExists(ConnectContext context, String dbName, String tableName) throws StarRocksConnectorException {
        try {
            getTable(context, dbName, tableName);
            return true;
        } catch (NoSuchTableException e) {
            return false;
        }
    }

    default boolean createView(ConnectContext context, String catalogName, ConnectorViewDefinition connectorViewDefinition,
                               boolean replace) {
        return createViewDefault(context, connectorViewDefinition.getDatabaseName(), connectorViewDefinition, replace);
    }

    default boolean createViewDefault(ConnectContext context, String catalogName, ConnectorViewDefinition definition,
                                      boolean replace) {
        Schema schema = IcebergApiConverter.toIcebergApiSchema(definition.getColumns());
        Namespace ns = convertDbNameToNamespace(definition.getDatabaseName());
        ViewBuilder viewBuilder = getViewBuilder(context, TableIdentifier.of(ns, definition.getViewName()));
        viewBuilder = viewBuilder.withSchema(schema)
                .withQuery(STARROCKS_DIALECT, definition.getInlineViewDef())
                .withDefaultNamespace(ns)
                .withDefaultCatalog(definition.getCatalogName())
                .withProperties(buildViewProperties(definition, catalogName))
                .withLocation(defaultTableLocation(context, ns, definition.getViewName()));

        if (replace) {
            try {
                viewBuilder.createOrReplace();
            } catch (RESTException re) {
                DEFAULT_LOGGER.error("Failed to create view using Iceberg Catalog, for dbName {} viewName {}",
                        definition.getDatabaseName(), definition.getViewName(), re);
                throw new StarRocksConnectorException("Failed to create view using Iceberg Catalog",
                        new RuntimeException("Failed to create view using Iceberg Catalog, exception: " + re.getMessage(), re));
            }
        } else {
            viewBuilder.create();
        }

        return true;
    }

    default ViewBuilder getViewBuilder(ConnectContext context, TableIdentifier identifier) {
        throw new StarRocksConnectorException("This catalog doesn't support creating/alter views");
    }

    /**
     * Create the Iceberg spec materialized view (Mechanism C): an Iceberg View whose current version carries a
     * storageTable identifier pointing at the backing &lt;mv&gt;__storage table.
     */
    default boolean createMaterializedViewStorageView(ConnectContext context, String catalogName,
                                                      ConnectorViewDefinition definition,
                                                      TableIdentifier storageTable, boolean replace) {
        Schema schema = IcebergApiConverter.toIcebergApiSchema(definition.getColumns());
        Namespace ns = convertDbNameToNamespace(definition.getDatabaseName());
        ViewBuilder viewBuilder = getViewBuilder(context, TableIdentifier.of(ns, definition.getViewName()));
        viewBuilder = viewBuilder.withSchema(schema)
                .withQuery(STARROCKS_DIALECT, definition.getInlineViewDef())
                .withDefaultNamespace(ns)
                .withDefaultCatalog(definition.getCatalogName())
                .withProperties(buildViewProperties(definition, catalogName))
                .withLocation(defaultTableLocation(context, ns, definition.getViewName()))
                .withStorageTableIdentifier(storageTable);
        if (replace) {
            viewBuilder.createOrReplace();
        } else {
            viewBuilder.create();
        }
        return true;
    }

    default boolean alterView(ConnectContext context, View currentView, ConnectorViewDefinition connectorViewDefinition) {
        return alterViewDefault(context, currentView, connectorViewDefinition);
    }

    default boolean alterViewDefault(ConnectContext context, View currentView, ConnectorViewDefinition definition) {

        Namespace ns = convertDbNameToNamespace(definition.getDatabaseName());
        ViewBuilder viewBuilder = getViewBuilder(context, TableIdentifier.of(ns, definition.getViewName()));
        Map<String, String> properties = currentView.properties();
        Map<String, String> alterProperties = definition.getProperties();

        boolean isAlterProperties = alterProperties != null && !alterProperties.isEmpty();
        if (isAlterProperties) {
            properties = Maps.newHashMap(properties);
            properties.putAll(alterProperties);
        }

        Schema schema = isAlterProperties ? currentView.schema() :
                IcebergApiConverter.toIcebergApiSchema(definition.getColumns());
        ViewVersion currentViewVersion = currentView.currentVersion();

        viewBuilder = viewBuilder.withSchema(schema)
                .withDefaultNamespace(currentViewVersion.defaultNamespace())
                .withDefaultCatalog(currentViewVersion.defaultCatalog())
                .withProperties(properties)
                .withLocation(currentView.location());

        for (ViewRepresentation viewRepresentation : currentViewVersion.representations()) {
            if (!(viewRepresentation instanceof SQLViewRepresentation sqlViewRepresentation)) {
                throw new StarRocksConnectorException("Only support SQL view representation, do not support [{}] type view",
                        viewRepresentation.type());
            }
            if (definition.getAlterDialectType() != AlterViewStmt.AlterDialectType.MODIFY ||
                    !sqlViewRepresentation.dialect().equals(STARROCKS_DIALECT)) {
                viewBuilder = viewBuilder.withQuery(sqlViewRepresentation.dialect(), sqlViewRepresentation.sql());
            }
        }

        if (definition.getInlineViewDef() != null) {
            viewBuilder = viewBuilder.withQuery(STARROCKS_DIALECT, definition.getInlineViewDef());
        }
        viewBuilder.createOrReplace();

        return true;
    }

    default boolean dropView(ConnectContext context, String dbName, String viewName) {
        throw new StarRocksConnectorException("This catalog doesn't support dropping views");
    }

    default View getView(ConnectContext context, String dbName, String viewName) {
        throw new StarRocksConnectorException("This catalog doesn't loading iceberg view");
    }

    /**
     * Register an existing table in the catalog using the given metadata file location.
     *
     * @param context The connect context
     * @param dbName The database name
     * @param tableName The table name
     * @param metadataFileLocation The location of the metadata file
     * @return true if the table was successfully registered, false otherwise
     */
    default boolean registerTable(ConnectContext context, String dbName, String tableName, String metadataFileLocation) {
        throw new StarRocksConnectorException("This catalog doesn't support registering tables");
    }

    default void deleteUncommittedDataFiles(List<String> fileLocations) {
    }

    default void refreshTable(String dbName, String tableName, ConnectContext ctx, ExecutorService refreshExecutor) {
    }

    default void invalidateTableCache(String dbName, String tableName) {
    }

    default void invalidatePartitionCache(String dbName, String tableName) {
    }

    default void invalidateCache(String dbName, String tableName) {
    }

    /** Releases clients and threads owned by this catalog; called when its connector shuts down. */
    default void shutdown() {
    }

    // The columns of `columnNames` (in `schema`) whose file statistics a scan of `table` serves from the manifest
    // cache, so requesting them costs neither a manifest re-read nor cache memory. None without a manifest cache.
    default Set<String> statsColumnsKeptByManifestCache(Table table, Schema schema, Set<String> columnNames) {
        return Set.of();
    }

    default StarRocksIcebergTableScan getTableScan(Table table, StarRocksIcebergTableScanContext srScanContext) {
        return new StarRocksIcebergTableScan(
                table,
                table.schema(),
                newTableScanContext(table, srScanContext),
                srScanContext);
    }

    default Map<String, String> getCatalogProperties() {
        return new HashMap<>();
    }

    default String defaultTableLocation(ConnectContext context, Namespace ns, String tableName) {
        Map<String, String> properties = loadNamespaceMetadata(context, ns);
        String databaseLocation = properties.get(LOCATION_PROPERTY);
        checkArgument(databaseLocation != null, "location must be set for %s.%s", ns, tableName);

        if (databaseLocation.endsWith("/")) {
            return databaseLocation + tableName;
        } else {
            return databaseLocation + "/" + tableName;
        }
    }

    default Map<String, String> loadNamespaceMetadata(ConnectContext context, Namespace ns) {
        return new HashMap<>();
    }

    default Map<String, Long> estimateCount() {
        return new HashMap<>();
    }

    // --------------- partition APIs ---------------
    default Map<String, Partition> getPartitions(IcebergTable icebergTable, long snapshotId, ExecutorService executorService) {
        Table nativeTable = icebergTable.getNativeTable();
        Map<String, Partition> partitionMap = Maps.newHashMap();
        PartitionsTable partitionsTable = (PartitionsTable) MetadataTableUtils.
                createMetadataTableInstance(nativeTable, MetadataTableType.PARTITIONS);
        TableScan tableScan = partitionsTable.newScan();
        if (snapshotId != -1) {
            tableScan = tableScan.useSnapshot(snapshotId);
        }
        if (executorService != null) {
            tableScan = tableScan.planWith(executorService);
        }
        Logger logger = getLogger();

        // TODO: ideally we should know if table is partitioned under a snapshotId.
        // but currently we just did it in a very wild way.
        if (nativeTable.spec().isUnpartitioned()) {
            Partition partition = null;
            try (CloseableIterable<FileScanTask> tasks = tableScan.planFiles()) {
                for (FileScanTask task : tasks) {
                    // partitionsTable Table schema :
                    // record_count,
                    // file_count,
                    // total_data_file_size_in_bytes,
                    // position_delete_record_count,
                    // position_delete_file_count,
                    // equality_delete_record_count,
                    // equality_delete_file_count,
                    // last_updated_at,
                    // last_updated_snapshot_id
                    try (CloseableIterable<StructLike> rows = task.asDataTask().rows()) {
                        for (StructLike row : rows) {
                            // Get the last updated time of the table according to the table schema
                            // last_updated_at can be null if the referenced snapshot has been expired.
                            // Use Long wrapper to avoid NPE during auto-unboxing.
                            long lastUpdated = getPartitionLastUpdatedTime(icebergTable, row,
                                    UNPARTITIONED_LAST_UPDATED_AT_COLUMN_INDEX,
                                    EMPTY_PARTITION_NAME, snapshotId);
                            long version = getPartitionVersion(row,
                                    UNPARTITIONED_RECORD_COUNT_COLUMN_INDEX,
                                    UNPARTITIONED_FILE_COUNT_COLUMN_INDEX,
                                    UNPARTITIONED_TOTAL_DATA_FILE_SIZE_COLUMN_INDEX,
                                    UNPARTITIONED_POSITION_DELETE_RECORD_COUNT_COLUMN_INDEX,
                                    UNPARTITIONED_POSITION_DELETE_FILE_COUNT_COLUMN_INDEX,
                                    UNPARTITIONED_EQUALITY_DELETE_RECORD_COUNT_COLUMN_INDEX,
                                    UNPARTITIONED_EQUALITY_DELETE_FILE_COUNT_COLUMN_INDEX,
                                    EMPTY_PARTITION_NAME);
                            partition = new Partition(lastUpdated, version);
                            partition.setRecordCount(readPartitionLong(row, UNPARTITIONED_RECORD_COUNT_COLUMN_INDEX));
                            partition.setPositionDeleteRecordCount(
                                    readPartitionLong(row, UNPARTITIONED_POSITION_DELETE_RECORD_COUNT_COLUMN_INDEX));
                            partition.setEqualityDeleteRecordCount(
                                    readPartitionLong(row, UNPARTITIONED_EQUALITY_DELETE_RECORD_COUNT_COLUMN_INDEX));
                            break;
                        }
                    }
                }
                if (partition == null) {
                    long tableLatestSnapshotTime = getTableLatestSnapshotTime(icebergTable, logger);
                    long tableLatestSnapshotVersion = getTableLatestSnapshotVersion(icebergTable, logger);
                    logger.warn("The unpartitioned table [{}] has no partitions in PartitionsTable, " +
                            "using {} as last updated time", nativeTable.name(), tableLatestSnapshotTime);
                    partition = new Partition(tableLatestSnapshotTime, tableLatestSnapshotVersion);
                }
                partitionMap.put(EMPTY_PARTITION_NAME, partition);
            } catch (IOException e) {
                throw new StarRocksConnectorException("Failed to get partitions for table: " + nativeTable.name(), e);
            }
        } else {
            // For partition table, we need to get all partitions from PartitionsTable.
            IcebergPartitionSpecResolver specResolver =
                    new IcebergPartitionSpecResolver(nativeTable, snapshotId, executorService);
            try (CloseableIterable<FileScanTask> tasks = tableScan.planFiles()) {
                for (FileScanTask task : tasks) {
                    // partitionsTable Table schema :
                    // partition,
                    // spec_id,
                    // record_count,
                    // file_count,
                    // total_data_file_size_in_bytes,
                    // position_delete_record_count,
                    // position_delete_file_count,
                    // equality_delete_record_count,
                    // equality_delete_file_count,
                    // last_updated_at,
                    // last_updated_snapshot_id
                    try (CloseableIterable<StructLike> rows = task.asDataTask().rows()) {
                        for (StructLike row : rows) {
                            // Get the partition data/spec id/last updated time according to the table schema
                            StructProjection partitionData = row.get(PARTITION_DATA_COLUMN_INDEX, StructProjection.class);
                            int specId = row.get(SPEC_ID_COLUMN_INDEX, Integer.class);
                            // The spec id is a placeholder when every snapshot that wrote the partition has expired.
                            boolean isPlaceholder = specId == IcebergPartitionSpecResolver.PLACEHOLDER_SPEC_ID &&
                                    row.get(PARTITION_LAST_UPDATED_SNAPSHOT_ID_COLUMN_INDEX, Long.class) == null;
                            PartitionSpec spec = isPlaceholder ?
                                    specResolver.resolve(partitionData) : nativeTable.specs().get(specId);

                            // Old partition specs may be referenced in metadata even if they have been deleted. Skip them.
                            if (spec == null) {
                                continue;
                            }

                            String partitionName =
                                    PartitionUtil.convertIcebergPartitionToPartitionName(nativeTable, spec, partitionData);
                            long lastUpdated =
                                    getPartitionLastUpdatedTime(icebergTable, row, PARTITION_LAST_UPDATED_AT_COLUMN_INDEX,
                                            partitionName, snapshotId);
                            long version = getPartitionVersion(row,
                                    PARTITION_RECORD_COUNT_COLUMN_INDEX,
                                    PARTITION_FILE_COUNT_COLUMN_INDEX,
                                    PARTITION_TOTAL_DATA_FILE_SIZE_COLUMN_INDEX,
                                    PARTITION_POSITION_DELETE_RECORD_COUNT_COLUMN_INDEX,
                                    PARTITION_POSITION_DELETE_FILE_COUNT_COLUMN_INDEX,
                                    PARTITION_EQUALITY_DELETE_RECORD_COUNT_COLUMN_INDEX,
                                    PARTITION_EQUALITY_DELETE_FILE_COUNT_COLUMN_INDEX,
                                    partitionName);
                            Partition partition = new Partition(lastUpdated, version, spec.specId());
                            partition.setRecordCount(readPartitionLong(row, PARTITION_RECORD_COUNT_COLUMN_INDEX));
                            partition.setPositionDeleteRecordCount(
                                    readPartitionLong(row, PARTITION_POSITION_DELETE_RECORD_COUNT_COLUMN_INDEX));
                            partition.setEqualityDeleteRecordCount(
                                    readPartitionLong(row, PARTITION_EQUALITY_DELETE_RECORD_COUNT_COLUMN_INDEX));
                            partition.setDataFileCount(readPartitionNumber(row, PARTITION_FILE_COUNT_COLUMN_INDEX));
                            partition.setDataFileSizeInBytes(
                                    readPartitionNumber(row, PARTITION_TOTAL_DATA_FILE_SIZE_COLUMN_INDEX));
                            partitionMap.put(partitionName, partition);
                        }
                    }
                }
            } catch (IOException e) {
                throw new StarRocksConnectorException("Failed to get partitions for table: " + nativeTable.name(), e);
            }
        }
        return partitionMap;
    }

    // Reads a long column (e.g. record_count, *_delete_record_count) from a PARTITIONS metadata-table row.
    // Returns -1 (unknown) on any absence/error, so callers degrade gracefully rather than failing.
    private long readPartitionLong(StructLike row, int columnIndex) {
        if (row == null) {
            return -1;
        }
        try {
            Long recordCount = row.get(columnIndex, Long.class);
            return recordCount == null ? -1 : recordCount;
        } catch (Exception e) {
            return -1;
        }
    }

    // file_count is an int column and total_data_file_size_in_bytes a long one; read either as a long.
    private long readPartitionNumber(StructLike row, int columnIndex) {
        if (row == null) {
            return -1;
        }
        try {
            Number value = row.get(columnIndex, Number.class);
            return value == null ? -1 : value.longValue();
        } catch (Exception e) {
            return -1;
        }
    }

    private long getPartitionLastUpdatedTime(IcebergTable icebergTable, StructLike row,
                                             int columnIndex, String partitionName,
                                             long snapshotId) {
        Table nativeTable = icebergTable.getNativeTable();
        Logger logger = getLogger();
        // Iceberg PARTITIONS metadata table exposes last_updated_at in microseconds. Keep the fallback path in the
        // same unit because com.starrocks.connector.iceberg.Partition reports MICROSECONDS to downstream callers.
        //
        // last_updated_at can be null if the referenced snapshot has been expired. Use Long wrapper to avoid NPE
        // during auto-unboxing.
        long lastUpdated = -1;
        if (row != null) {
            try {
                Long lastUpdatedWrapper = row.get(columnIndex, Long.class);
                if (lastUpdatedWrapper != null) {
                    lastUpdated = lastUpdatedWrapper;
                }
            } catch (Exception e) {
                logger.warn("Failed to get last_updated_at for partition [{}] of table [{}] " +
                                "under snapshot [{}]", partitionName, nativeTable.name(), snapshotId, e);
            }
        }
        return lastUpdated;
    }

    private long getPartitionVersion(StructLike row,
                                     int recordCountIndex, int fileCountIndex, int totalSizeIndex,
                                     int posDeleteRecordCountIndex, int posDeleteFileCountIndex,
                                     int eqDeleteRecordCountIndex, int eqDeleteFileCountIndex,
                                     String partitionName) {
        // Always use a partition-specific stats fingerprint as the version token.
        // This keeps the version space uniform regardless of whether the partition's
        // last_updated_snapshot_id references a live or GC'd snapshot, so A→C transitions
        // (snapshot expires between two MV refreshes) do not cause a spurious refresh.
        // modifiedTime (last_updated_at) is stored separately and used as the real wall-clock signal.
        return computePartitionStatsFingerprint(row,
                recordCountIndex, fileCountIndex, totalSizeIndex,
                posDeleteRecordCountIndex, posDeleteFileCountIndex,
                eqDeleteRecordCountIndex, eqDeleteFileCountIndex,
                partitionName);
    }

    private long computePartitionStatsFingerprint(StructLike row,
                                                  int recordCountIndex,
                                                  int fileCountIndex,
                                                  int totalSizeIndex,
                                                  int posDeleteRecordCountIndex,
                                                  int posDeleteFileCountIndex,
                                                  int eqDeleteRecordCountIndex,
                                                  int eqDeleteFileCountIndex,
                                                  String partitionName) {
        Logger logger = getLogger();
        try {
            long rc = getStatsColumnAsLong(row, recordCountIndex);
            long fc = getStatsColumnAsLong(row, fileCountIndex);
            long ts = getStatsColumnAsLong(row, totalSizeIndex);
            long posDeleteRc = getStatsColumnAsLong(row, posDeleteRecordCountIndex);
            long posDeleteFc = getStatsColumnAsLong(row, posDeleteFileCountIndex);
            long eqDeleteRc = getStatsColumnAsLong(row, eqDeleteRecordCountIndex);
            long eqDeleteFc = getStatsColumnAsLong(row, eqDeleteFileCountIndex);
            // Include all data and delete file stats so that delete-only operations
            // (position deletes, equality deletes) or rewrites that preserve data file
            // counts but change delete files are correctly detected as changes.
            // Produce a non-negative 31-bit hash to satisfy the >= 0 sentinel check in DefaultTraits.
            return (long) Objects.hash(rc, fc, ts, posDeleteRc, posDeleteFc, eqDeleteRc, eqDeleteFc) & 0x7FFFFFFFL;
        } catch (Exception e) {
            logger.error("Failed to compute stats fingerprint for partition [{}]", partitionName, e);
            return -1L;
        }
    }

    private long getStatsColumnAsLong(StructLike row, int columnIndex) {
        Number value = row.get(columnIndex, Number.class);
        return value != null ? value.longValue() : 0L;
    }

    private long getTableLatestSnapshotTime(IcebergTable icebergTable,
                                            Logger logger) {
        Table nativeTable = icebergTable.getNativeTable();
        // currentSnapshot() is Iceberg's canonical pointer to the latest snapshot in the table's current metadata.
        // We intentionally do not scan table.snapshots(): the fallback only needs the current head snapshot time.
        Snapshot snapshot = nativeTable.currentSnapshot();
        if (snapshot == null) {
            logger.warn("The table [{}] has no current snapshot, using -1 as last updated time",
                    nativeTable.name());
            return -1;
        }
        // Keep the same unit as PARTITIONS.last_updated_at and Partition#getModifiedTimeUnit().
        return TimeUnit.MILLISECONDS.toMicros(snapshot.timestampMillis());
    }

    private long getTableLatestSnapshotVersion(IcebergTable icebergTable,
                                               Logger logger) {
        Table nativeTable = icebergTable.getNativeTable();
        Snapshot snapshot = nativeTable.currentSnapshot();
        if (snapshot == null) {
            logger.warn("The table [{}] has no current snapshot, using -1 as version", nativeTable.name());
            return -1;
        }
        // sequenceNumber is Iceberg's monotonic snapshot version within a table. Use it for MV refresh detection
        // because snapshot timestamps are not guaranteed to be strictly increasing.
        return snapshot.sequenceNumber();
    }

    default List<String> listPartitionNames(IcebergTable icebergTable,
                                            ConnectorMetadataRequestContext requestContext,
                                            ExecutorService executorService) {
        Table nativeTable = icebergTable.getNativeTable();

        if (nativeTable.spec().isUnpartitioned()) {
            return List.of();
        } else {
            // Call public method so subclasses can override and optimize this method.
            Map<String, Partition> partitionMap = getPartitions(icebergTable, requestContext.getSnapshotId(), executorService);
            return new ArrayList<>(partitionMap.keySet());
        }
    }

    /**
     * Get partition info by names using the current (live) snapshot.
     */
    default List<Partition> getPartitionsByNames(IcebergTable icebergTable,
                                                 ExecutorService executorService,
                                                 List<String> partitionNames) {
        Table nativeTable = icebergTable.getNativeTable();
        long snapshotId = -1;
        if (nativeTable.currentSnapshot() != null) {
            snapshotId = nativeTable.currentSnapshot().snapshotId();
        }
        return getPartitionsByNames(icebergTable, snapshotId, executorService, partitionNames);
    }

    /**
     * Get partition info by names at a specific snapshot.
     * @param snapshotId the Iceberg snapshot ID to read partitions from, or -1 for current snapshot
     */
    default List<Partition> getPartitionsByNames(IcebergTable icebergTable,
                                                 long snapshotId,
                                                 ExecutorService executorService,
                                                 List<String> partitionNames) {
        Table nativeTable = icebergTable.getNativeTable();
        // Call public method so subclasses can override and optimize this method.
        Map<String, Partition> partitionMap = getPartitions(icebergTable, snapshotId, executorService);
        if (nativeTable.spec().isUnpartitioned()) {
            return List.of(partitionMap.get(EMPTY_PARTITION_NAME));
        } else {
            ImmutableList.Builder<Partition> partitions = ImmutableList.builder();
            partitionNames.forEach(partitionName -> partitions.add(partitionMap.get(partitionName)));
            return partitions.build();
        }
    }
}
